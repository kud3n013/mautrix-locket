package locket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rivo/uniseg"
)

func (c *Client) latest(ctx context.Context, syncToken string, lastFetchMs int64, excluded []string) (result, error) {
	p := object{"should_count_missed_moments": true, "excluded_users": excluded, "fetch_streak": false}
	if syncToken != "" {
		p["sync_token"] = syncToken
	}
	if lastFetchMs > 0 {
		p["last_fetch"] = int64Value(lastFetchMs)
	}
	return c.call(ctx, "getLatestMomentV2", p)
}

func (c *Client) GetLatestMoments(ctx context.Context, syncToken string, lastFetchMs int64) (*FeedBatch, error) {
	batch := &FeedBatch{SyncToken: syncToken, LastFetch: time.Now().UnixMilli()}
	r, err := c.latest(ctx, syncToken, lastFetchMs, []string{})
	if err != nil {
		return nil, err
	}
	if r.SyncToken != "" {
		batch.SyncToken = r.SyncToken
	}
	if r.Status == 304 {
		return batch, nil
	}
	batch.Moments, err = parseMoments(r)
	if err != nil {
		return nil, err
	}
	if syncToken != "" && lastFetchMs > 0 && len(batch.Moments) > 0 {
		if batch.Moments, err = c.otherNewMoments(ctx, batch.Moments, syncToken, time.UnixMilli(lastFetchMs).Add(-feedOverlap)); err != nil {
			return nil, err
		}
	}
	sort.SliceStable(batch.Moments, func(i, j int) bool { return batch.Moments[i].CreatedAt.Before(batch.Moments[j].CreatedAt) })
	// The reference uses canonical IDs as feed cursors. Keep the newest boundary for forward sync.
	if r.SyncToken == "" && len(batch.Moments) > 0 {
		batch.SyncToken = batch.Moments[len(batch.Moments)-1].ID
	}
	return batch, nil
}

// Covers clock differences and uploads that take a while.
const feedOverlap = 5 * time.Minute

// otherNewMoments adds moments that are hidden behind the newest one. A live
// account gets only one moment per request, so this asks again without the
// authors seen so far until nothing newer than since is left. Of several new
// moments by the same friend, Locket still shows only the last.
func (c *Client) otherNewMoments(ctx context.Context, moments []Moment, syncToken string, since time.Time) ([]Moment, error) {
	seen := map[string]bool{syncToken: true}
	var excluded []string
	fresh := moments
	for len(fresh) > 0 {
		for _, m := range fresh {
			seen[m.ID] = true
			if !slices.Contains(excluded, m.AuthorUID) {
				excluded = append(excluded, m.AuthorUID)
			}
		}
		r, err := c.latest(ctx, "", 0, excluded)
		if err != nil {
			return nil, err
		}
		if r.Status == 304 {
			break
		}
		page, err := parseMoments(r)
		if err != nil {
			break // An empty object instead of a list, for example.
		}
		fresh = slices.DeleteFunc(page, func(m Moment) bool {
			return seen[m.ID] || slices.Contains(excluded, m.AuthorUID) || !m.CreatedAt.After(since)
		})
		moments = append(moments, fresh...)
	}
	return moments, nil
}

// parseMoments keeps the order of the response.
func parseMoments(r result) ([]Moment, error) {
	var moments []Moment
	var rows []struct {
		Moment
		Date struct {
			Seconds int64 `json:"_seconds"`
			Nanos   int64 `json:"_nanoseconds"`
		} `json:"date"`
		Overlays []struct {
			Text string `json:"alt_text"`
			Kind string `json:"overlay_type"`
		}
		// Neither field is documented by the references, so tolerate any shape.
		SentToAll  json.RawMessage `json:"sent_to_all"`
		Recipients json.RawMessage `json:"recipients"`
	}
	if json.Unmarshal(r.Data, &rows) != nil || rows == nil {
		return nil, errors.New("invalid moment feed")
	}
	for _, row := range rows {
		m := row.Moment
		if !ValidID(m.ID) || !ValidID(m.AuthorUID) {
			continue
		}
		if row.Date.Seconds > 0 {
			m.CreatedAt = time.Unix(row.Date.Seconds, row.Date.Nanos)
		}
		if string(row.SentToAll) != "true" {
			var to []string
			if json.Unmarshal(row.Recipients, &to) == nil {
				m.Recipients = to
			}
		}
		for _, ov := range row.Overlays {
			if m.Caption == "" && ov.Kind == "caption" {
				m.Caption = ov.Text
			}
		}
		moments = append(moments, m)
	}
	return moments, nil
}

func (c *Client) PostMoment(ctx context.Context, req PostMomentRequest) (string, error) {
	if !trustedStorage(req.ThumbnailURL) || (req.VideoURL != "" && !trustedStorage(req.VideoURL)) {
		return "", errors.New("invalid moment media URL")
	}
	for _, id := range req.Recipients {
		if !ValidID(id) {
			return "", errors.New("invalid recipient")
		}
	}
	overlays := []object{}
	if req.Caption != "" {
		overlays = append(overlays, object{"overlay_type": "caption", "overlay_id": "caption:standard", "alt_text": req.Caption,
			"data": object{"type": "standard", "text": req.Caption, "text_color": "#FFFFFF", "max_lines": int64Value(1),
				"background": object{"material_blur": "ultra_thin", "colors": []string{}}}})
	}
	if req.Recipients == nil {
		req.Recipients = []string{}
	}
	p := object{"thumbnail_url": req.ThumbnailURL, "overlays": overlays, "sent_to_self_only": false,
		"sent_to_all": len(req.Recipients) == 0, "recipients": req.Recipients, "md5": fmt.Sprintf("%s_%d", randomHex(), time.Now().Unix())}
	if req.VideoURL != "" {
		p["video_url"] = req.VideoURL
	}
	r, err := c.call(ctx, "postMomentV2", p)
	if err != nil {
		return "", err
	}
	var v struct {
		Canonical string `json:"canonical_uid"`
		ID        string
	}
	if json.Unmarshal(r.Data, &v) != nil {
		return "", errors.New("invalid post result")
	}
	if v.Canonical == "" {
		v.Canonical = v.ID
	}
	if !ValidID(v.Canonical) {
		return "", errors.New("missing posted moment ID")
	}
	return v.Canonical, nil
}

func (c *Client) ReactToMoment(ctx context.Context, id, emoji string) error {
	if !ValidID(id) || emoji == "" {
		return errors.New("invalid reaction")
	}
	_, err := c.call(ctx, "reactToMoment", object{"moment_uid": id, "reaction": emoji, "from_memory": false, "intensity": int64Value(0)})
	return err
}

func (c *Client) momentReactionDocs(ctx context.Context, id string) ([]document, error) {
	if !ValidID(id) {
		return nil, errors.New("invalid moment ID")
	}
	q := url.Values{"pageSize": {"200"}}
	var docs []document
	for {
		p, err := c.list(ctx, "moments/"+id+"/reactions", q)
		if err != nil {
			return nil, fmt.Errorf("moment reactions: %w", err)
		}
		docs = append(docs, p.Documents...)
		if p.NextPageToken == "" {
			return docs, nil
		}
		q.Set("pageToken", p.NextPageToken)
	}
}

// GetMomentReactions totals the reactions per friend and emoji. Repeated taps
// count whether Locket stores them as several documents or as one repeated string.
func (c *Client) GetMomentReactions(ctx context.Context, momentUID string) ([]MomentReaction, error) {
	docs, err := c.momentReactionDocs(ctx, momentUID)
	if err != nil {
		return nil, err
	}
	var out []MomentReaction
	index := map[[2]string]int{}
	for _, d := range docs {
		user := d.Fields["user"].String
		if !ValidID(user) {
			continue
		}
		for g := uniseg.NewGraphemes(d.Fields["string"].String); g.Next(); {
			key := [2]string{user, g.Str()}
			i, ok := index[key]
			if !ok {
				i = len(out)
				index[key] = i
				out = append(out, MomentReaction{MomentUID: momentUID, UserUID: user, Emoji: g.Str()})
			}
			out[i].Count++
		}
	}
	return out, nil
}

// FeedFields lists the field names in a feed response, without any values.
func (c *Client) FeedFields(ctx context.Context) ([]string, error) {
	r, err := c.latest(ctx, "", 0, []string{})
	if err != nil {
		return nil, err
	}
	var rows []map[string]json.RawMessage
	if json.Unmarshal(r.Data, &rows) != nil {
		return nil, errors.New("invalid moment feed")
	}
	return fieldNames(rows), nil
}

// MomentReactionFields lists the field names in a moment's reaction documents.
func (c *Client) MomentReactionFields(ctx context.Context, momentUID string) ([]string, error) {
	docs, err := c.momentReactionDocs(ctx, momentUID)
	if err != nil {
		return nil, err
	}
	rows := make([]map[string]field, len(docs))
	for i, d := range docs {
		rows[i] = d.Fields
	}
	return fieldNames(rows), nil
}

func fieldNames[T any](rows []map[string]T) []string {
	names := map[string]bool{}
	for _, row := range rows {
		for name := range row {
			names[name] = true
		}
	}
	return slices.Sorted(maps.Keys(names))
}

func (c *Client) DeleteMoment(ctx context.Context, id string) error {
	if !ValidID(id) {
		return errors.New("invalid moment ID")
	}
	_, err := c.call(ctx, "deleteMomentV2", object{"moment_uid": id, "canonical_uid": id})
	return err
}

const MaxVideoBytes = (6 << 20) - 1
const storageHost = "firebasestorage.googleapis.com"

func trustedStorage(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.User == nil && u.Hostname() == storageHost && (u.Port() == "" || u.Port() == "443")
}

func (c *Client) UploadMedia(ctx context.Context, data []byte, mime string) (string, error) {
	bucket, folder, suffix := "locket-img", "thumbnails", ".webp"
	if mime == "video/mp4" {
		bucket, folder, suffix = "locket-video", "videos", ".mp4"
		if len(data) > MaxVideoBytes {
			return "", errors.New("video exceeds Locket size limit")
		}
	} else if mime != "image/webp" {
		return "", errors.New("expected WebP or MP4")
	}
	if len(data) == 0 {
		return "", errors.New("empty upload")
	}
	s, err := c.valid(ctx, "")
	if err != nil {
		return "", err
	}
	path := "users/" + s.UID + "/moments/" + folder + "/" + randomHex()[:20] + suffix
	target := "https://" + storageHost + "/v0/b/" + bucket + "/o/" + url.PathEscape(path)
	body, _ := json.Marshal(object{"bucket": "", "contentType": mime, "name": path, "metadata": object{"visibility": "private", "creator": s.UID}, "cacheControl": "public, max-age=604800"})
	h := make(http.Header)
	h.Set("Content-Type", "application/json; charset=UTF-8")
	h.Set("X-Goog-Upload-Protocol", "resumable")
	h.Set("X-Goog-Upload-Command", "start")
	h.Set("X-Goog-Upload-Content-Type", mime)
	h.Set("X-Goog-Upload-Content-Length", strconv.Itoa(len(data)))
	h.Set("X-Firebase-Storage-Version", "ios/12.12.1")
	h.Set("X-Firebase-GMPID", "1:641029076083:ios:cc8eb46290d69b234fa606")
	h.Set("User-Agent", userAgent+" (GTMSUF/1)")
	_, headers, err := c.authorized(ctx, "POST", target+"?uploadType=resumable&name="+url.QueryEscape(path), "Firebase", h, body)
	if err != nil {
		return "", err
	}
	dest := headers.Get("X-Goog-Upload-URL")
	if !trustedStorage(dest) {
		return "", errors.New("missing or untrusted upload destination")
	}
	put := make(http.Header)
	put.Set("Content-Type", "application/octet-stream")
	put.Set("X-Goog-Upload-Protocol", "resumable")
	put.Set("X-Goog-Upload-Command", "upload, finalize")
	put.Set("X-Goog-Upload-Offset", "0")
	put.Set("X-Goog-Upload-Content-Length", strconv.Itoa(len(data)))
	raw, _, err := c.do(ctx, "PUT", dest, put, data, maxResponse)
	if err != nil {
		return "", err
	}
	var v struct{ DownloadTokens string }
	if json.Unmarshal(raw, &v) != nil || v.DownloadTokens == "" {
		return "", errors.New("missing storage download token")
	}
	token, _, _ := strings.Cut(v.DownloadTokens, ",")
	return target + "?alt=media&token=" + url.QueryEscape(token), nil
}

// ErrUnusableMedia means that retrying a media download can't help.
var ErrUnusableMedia = errors.New("unusable Locket media")

func (c *Client) DownloadMedia(ctx context.Context, raw string, video bool) ([]byte, string, error) {
	if !trustedStorage(raw) {
		return nil, "", fmt.Errorf("%w: untrusted URL", ErrUnusableMedia)
	}
	data, _, err := c.do(ctx, "GET", raw, make(http.Header), nil, maxResponse)
	if errors.Is(err, errResponseTooLarge) {
		return nil, "", fmt.Errorf("%w: %w", ErrUnusableMedia, err)
	} else if err != nil {
		return nil, "", err
	}
	mime := http.DetectContentType(data)
	if video && mime == "video/mp4" || !video && (mime == "image/webp" || mime == "image/jpeg" || mime == "image/png") {
		return data, mime, nil
	}
	return nil, "", fmt.Errorf("%w: unexpected format", ErrUnusableMedia)
}
