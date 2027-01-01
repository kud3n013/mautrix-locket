package locket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

func (c *Client) GetLatestMoments(ctx context.Context, syncToken string, lastFetchMs int64) (*FeedBatch, error) {
	p := object{"should_count_missed_moments": true, "excluded_users": []string{}, "fetch_streak": false}
	if syncToken != "" {
		p["sync_token"] = syncToken
	}
	if lastFetchMs > 0 {
		p["last_fetch"] = int64Value(lastFetchMs)
	}
	batch := &FeedBatch{SyncToken: syncToken, LastFetch: time.Now().UnixMilli()}
	r, err := c.call(ctx, "getLatestMomentV2", p)
	if err != nil {
		return nil, err
	}
	if r.SyncToken != "" {
		batch.SyncToken = r.SyncToken
	}
	if r.Status == 304 {
		return batch, nil
	}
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
		for _, ov := range row.Overlays {
			if m.Caption == "" && ov.Kind == "caption" {
				m.Caption = ov.Text
			}
		}
		batch.Moments = append(batch.Moments, m)
	}
	sort.SliceStable(batch.Moments, func(i, j int) bool { return batch.Moments[i].CreatedAt.Before(batch.Moments[j].CreatedAt) })
	// The reference uses canonical IDs as feed cursors. Keep the newest boundary for forward sync.
	if r.SyncToken == "" && len(batch.Moments) > 0 {
		batch.SyncToken = batch.Moments[len(batch.Moments)-1].ID
	}
	return batch, nil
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

func (c *Client) DownloadMedia(ctx context.Context, raw string, video bool) ([]byte, string, error) {
	if !trustedStorage(raw) {
		return nil, "", errors.New("untrusted media URL")
	}
	data, _, err := c.do(ctx, "GET", raw, make(http.Header), nil, maxResponse)
	if err != nil {
		return nil, "", err
	}
	mime := http.DetectContentType(data)
	if video && mime == "video/mp4" || !video && (mime == "image/webp" || mime == "image/jpeg" || mime == "image/png") {
		return data, mime, nil
	}
	return nil, "", errors.New("unexpected media format")
}
