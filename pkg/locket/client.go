// Package locket implements Locket Camera's Firebase and callable APIs.
// Protocol adapted from locketlam. See LICENSE.locketlam.
package locket

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	APIBaseURL   = "https://api.locketcamera.com"
	ChatWSURL    = "wss://api.locketcamera.com/wss_v2/chat"
	userAgent    = "com.locket.Locket/2.68.0 iPhone/17.4.1 hw/iPhone14,2"
	bundle       = "com.locket.Locket"
	refreshAhead = 5 * time.Minute
	maxResponse  = 16 << 20
)

type Client struct {
	httpClient                  *http.Client
	key, appCheck, installation string
	mu                          sync.Mutex
	session                     Session
	// Called under mu before returning a rotated session. Must not call back into Client.
	OnRefresh func(context.Context, Session) error

	friendsMu      sync.Mutex
	friends        []UserProfile
	friendsExpire  time.Time
	uidsMu         sync.Mutex
	uids           []string // of all friends
	uidsExpire     time.Time
	convMu         sync.Mutex
	conversationOf map[string]string // peer UID -> conversation ID
}

func NewClient(session Session) *Client {
	return &Client{
		httpClient: &http.Client{Timeout: 45 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		key:        os.Getenv("LOCKET_FIREBASE_API_KEY"), appCheck: os.Getenv("LOCKET_APP_CHECK"),
		installation: randomHex()[:22], session: session,
	}
}

func randomHex() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	return hex.EncodeToString(b[:])
}

func (c *Client) headers() http.Header {
	h := make(http.Header)
	h.Set("User-Agent", userAgent)
	h.Set("X-Ios-Bundle-Identifier", bundle)
	h.Set("Accept", "*/*")
	h.Set("Content-Type", "application/json")
	if c.appCheck != "" {
		h.Set("X-Firebase-AppCheck", c.appCheck)
	}
	return h
}

// HTTPError describes a rejected request. Error() is safe to log. Body is the
// start of the raw response, which only locketctl shows, on the user's terminal.
type HTTPError struct {
	Status int
	Code   string
	Body   string
}

const maxErrorBody = 4 << 10

func (e *HTTPError) Error() string { return fmt.Sprintf("Locket HTTP %d %s", e.Status, e.Code) }

var safeCode = regexp.MustCompile(`^[A-Z][A-Z_]{1,60}$`)

func responseError(status int, body []byte) *HTTPError {
	var v struct {
		Error struct{ Status, Message string }
	}
	_ = json.Unmarshal(body, &v)
	code := v.Error.Status
	if safeCode.MatchString(v.Error.Message) {
		code = v.Error.Message
	}
	if !safeCode.MatchString(code) {
		code = "request rejected"
	}
	if strings.Contains(strings.ToLower(string(body)), "app check") || strings.Contains(strings.ToLower(string(body)), "appcheck") {
		code = "App Check rejected"
	}
	return &HTTPError{status, code, string(body[:min(len(body), maxErrorBody)])}
}

var errResponseTooLarge = errors.New("response too large")

func readLimited(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, errors.New("response read failed")
	}
	if int64(len(b)) > limit {
		return nil, errResponseTooLarge
	}
	return b, nil
}

// Never expose request URLs (Firebase keys and media download tokens) or raw response bodies.
func (c *Client) do(ctx context.Context, method, target string, h http.Header, body []byte, limit int64) ([]byte, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return nil, nil, errors.New("invalid request URL")
	}
	req.Header = h.Clone()
	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, nil, errors.New("Locket network request failed")
	}
	defer resp.Body.Close()
	b, err := readLimited(resp.Body, limit)
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, nil, responseError(resp.StatusCode, b)
	}
	return b, resp.Header, nil
}

func (c *Client) LoginWithEmail(ctx context.Context, email, password string) (Session, error) {
	if email == "" || password == "" {
		return Session{}, errors.New("email and password required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	b, _ := json.Marshal(object{"email": email, "password": password, "returnSecureToken": true})
	return c.authenticate(ctx, "https://identitytoolkit.googleapis.com/v1/accounts:signInWithPassword", c.headers(), b)
}

func (c *Client) RefreshSession(ctx context.Context) (Session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.refresh(ctx)
}

func (c *Client) refresh(ctx context.Context) (Session, error) {
	if c.session.RefreshToken == "" {
		return Session{}, errors.New("missing refresh token")
	}
	h := c.headers()
	h.Del("X-Firebase-AppCheck")
	h.Set("Content-Type", "application/x-www-form-urlencoded")
	body := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {c.session.RefreshToken}}
	return c.authenticate(ctx, "https://securetoken.googleapis.com/v1/token", h, []byte(body.Encode()))
}

func (c *Client) authenticate(ctx context.Context, endpoint string, h http.Header, body []byte) (Session, error) {
	if c.key == "" {
		return Session{}, errors.New("set LOCKET_FIREBASE_API_KEY")
	}
	b, _, err := c.do(ctx, "POST", endpoint+"?key="+url.QueryEscape(c.key), h, body, maxResponse)
	if err != nil {
		return Session{}, err
	}
	var v struct {
		LocalID, IDToken, RefreshToken, ExpiresIn string
		UID                                       string `json:"user_id"`
		Token                                     string `json:"id_token"`
		Refresh                                   string `json:"refresh_token"`
		Expiry                                    string `json:"expires_in"`
	}
	if json.Unmarshal(b, &v) != nil {
		return Session{}, errors.New("invalid Firebase response")
	}
	if v.LocalID != "" {
		v.UID, v.Token, v.Refresh, v.Expiry = v.LocalID, v.IDToken, v.RefreshToken, v.ExpiresIn
	}
	secs, err := strconv.Atoi(v.Expiry)
	if err != nil || secs <= 0 || secs > 86400 || !ValidID(v.UID) || v.Token == "" || v.Refresh == "" {
		return Session{}, errors.New("incomplete Firebase response")
	}
	if c.session.UID != "" && c.session.UID != v.UID {
		return Session{}, errors.New("Firebase account changed")
	}
	s := Session{UID: v.UID, IDToken: v.Token, RefreshToken: v.Refresh, ExpiresAt: time.Now().Add(time.Duration(secs) * time.Second)}
	if c.OnRefresh != nil && c.session.RefreshToken != s.RefreshToken {
		if err = c.OnRefresh(ctx, s); err != nil {
			return Session{}, err
		}
	}
	c.session = s
	return s, nil
}

func (c *Client) valid(ctx context.Context, rejected string) (Session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session.IDToken == "" || c.session.IDToken == rejected || !time.Now().Before(c.session.ExpiresAt.Add(-refreshAhead)) {
		return c.refresh(ctx)
	}
	return c.session, nil
}

func (c *Client) authorized(ctx context.Context, method, target, scheme string, h http.Header, body []byte) ([]byte, http.Header, error) {
	var rejected string
	for {
		s, err := c.valid(ctx, rejected)
		if err != nil {
			return nil, nil, err
		}
		h.Set("Authorization", scheme+" "+s.IDToken)
		data, headers, err := c.do(ctx, method, target, h, body, maxResponse)
		var he *HTTPError
		if rejected == "" && errors.As(err, &he) && he.Status == 401 {
			rejected = s.IDToken
			continue
		}
		return data, headers, err
	}
}

type object map[string]any

func int64Value(n int64) object {
	return object{"@type": "type.googleapis.com/google.protobuf.Int64Value", "value": strconv.FormatInt(n, 10)}
}

type result struct {
	Status              int
	Data, Error, Errors json.RawMessage
	SyncToken           string `json:"sync_token"`
}

func (c *Client) call(ctx context.Context, method string, params object) (result, error) {
	params["analytics"] = object{
		"ios_version": "2.68.0.2523", "installation_id": c.installation, "platform": "ios",
		"experiments": object{"flag_18": int64Value(1203), "flag_7": int64Value(800), "flag_10": int64Value(505)},
	}
	b, err := json.Marshal(object{"data": params})
	if err != nil {
		return result{}, err
	}
	h := c.headers()
	h.Set("Content-Type", "application/json; charset=utf-8")
	raw, _, err := c.authorized(ctx, "POST", APIBaseURL+"/"+method, "Bearer", h, b)
	if err != nil {
		var he *HTTPError
		if method == "getLatestMomentV2" && errors.As(err, &he) && he.Status == http.StatusNotModified {
			return result{Status: http.StatusNotModified}, nil
		}
		return result{}, fmt.Errorf("%s: %w", method, err)
	}
	var wrapper struct{ Result json.RawMessage }
	if json.Unmarshal(raw, &wrapper) != nil {
		return result{}, errors.New("invalid Locket response")
	}
	if wrapper.Result != nil {
		raw = wrapper.Result
	}
	var r result
	if json.Unmarshal(raw, &r) != nil || string(raw) == "null" {
		return result{}, errors.New("invalid Locket result")
	}
	if (present(r.Error) || present(r.Errors)) && responseError(200, raw).Code == "App Check rejected" {
		return result{}, fmt.Errorf("%s: %w", method, responseError(200, raw))
	}
	if present(r.Error) || present(r.Errors) || (r.Status != 0 && r.Status != 200 && !(method == "getLatestMomentV2" && r.Status == 304)) {
		status := r.Status
		if status == 0 {
			status = http.StatusOK
		}
		return result{}, fmt.Errorf("%s: %w", method, responseError(status, raw))
	}
	if r.Data == nil {
		r.Data = raw
	}
	return r, nil
}

func present(v json.RawMessage) bool { return len(v) > 0 && string(v) != "null" && string(v) != "[]" }

var idPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

func ValidID(id string) bool { return idPattern.MatchString(id) }

func (c *Client) GetProfile(ctx context.Context, uid string) (*UserProfile, error) {
	if !ValidID(uid) {
		return nil, errors.New("invalid Locket UID")
	}
	r, err := c.call(ctx, "fetchUserV2", object{"user_uid": uid})
	if err != nil {
		return nil, err
	}
	var profile UserProfile
	if json.Unmarshal(r.Data, &profile) != nil || profile.UID != uid {
		return nil, errors.New("profile not found")
	}
	return &profile, nil
}

// GetMyProfile returns the logged-in account's profile. As in locketlam, names come
// from fetchUserV2 and the email and current photo from the Firebase account.
func (c *Client) GetMyProfile(ctx context.Context) (*UserProfile, error) {
	s, err := c.valid(ctx, "")
	if err != nil {
		return nil, err
	}
	profile, err := c.GetProfile(ctx, s.UID)
	if err != nil {
		return nil, err
	}
	email, photo, err := c.accountInfo(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		profile.Partial = true
		return profile, nil
	}
	if email != "" {
		profile.Email = email
	}
	// Accounts created through Apple or Google may carry a photo hosted elsewhere.
	if photo != "" && (profile.AvatarURL == "" || trustedStorage(photo)) {
		profile.AvatarURL = photo
	}
	return profile, nil
}

func (c *Client) accountInfo(ctx context.Context) (email, photo string, err error) {
	s, err := c.valid(ctx, "")
	if err != nil {
		return "", "", err
	}
	if c.key == "" {
		return "", "", errors.New("set LOCKET_FIREBASE_API_KEY")
	}
	h := c.headers()
	h.Del("X-Firebase-AppCheck")
	body, _ := json.Marshal(object{"idToken": s.IDToken})
	raw, _, err := c.do(ctx, "POST", "https://identitytoolkit.googleapis.com/v1/accounts:lookup?key="+url.QueryEscape(c.key), h, body, maxResponse)
	if err != nil {
		return "", "", err
	}
	var v struct {
		Users []struct {
			LocalID  string `json:"localId"`
			Email    string `json:"email"`
			PhotoURL string `json:"photoUrl"`
		} `json:"users"`
	}
	if json.Unmarshal(raw, &v) != nil || len(v.Users) == 0 || v.Users[0].LocalID != s.UID {
		return "", "", errors.New("invalid Firebase account response")
	}
	return v.Users[0].Email, v.Users[0].PhotoURL, nil
}

const maxAvatarBytes = 10 << 20

// DownloadBytes fetches an avatar. Profile URLs are set by other users, so only
// Locket's storage host is allowed.
func (c *Client) DownloadBytes(ctx context.Context, raw string) ([]byte, error) {
	if !trustedStorage(raw) {
		return nil, errors.New("untrusted avatar URL")
	}
	data, _, err := c.do(ctx, "GET", raw, make(http.Header), nil, maxAvatarBytes)
	return data, err
}

var invite = regexp.MustCompile(`locket\.camera(?:%2F|/)invites(?:%2F|/)([a-zA-Z0-9]+)`)
var username = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)

func (c *Client) GetProfileByUsername(ctx context.Context, name string) (*UserProfile, error) {
	if !username.MatchString(name) || name == "." || name == ".." {
		return nil, errors.New("invalid username")
	}
	raw, _, err := c.do(ctx, "GET", "https://locket.cam/"+name, http.Header{"User-Agent": {"com.locket.Locket/2.68.0 iPhone/27.0"}}, nil, 2<<20)
	if err != nil {
		return nil, err
	}
	m := invite.FindSubmatch(raw)
	if m == nil {
		return nil, errors.New("no public invite for username")
	}
	r, err := c.call(ctx, "fetchUserForInviteToken", object{"invite_token": string(m[1])})
	if err != nil {
		return nil, err
	}
	var v struct{ User *UserProfile }
	if json.Unmarshal(r.Data, &v) != nil {
		return nil, errors.New("invalid invite")
	}
	if v.User == nil {
		_ = json.Unmarshal(r.Data, &v.User)
	}
	if v.User == nil || !ValidID(v.User.UID) {
		return nil, errors.New("missing invite profile")
	}
	return v.User, nil
}
