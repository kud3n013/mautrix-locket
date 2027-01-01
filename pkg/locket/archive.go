package locket

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
)

// GetArchivePage reads the signed-in user's own timeline in the named Locket
// database. Unlike getLatestMomentV2, this contains older posts by the same
// author. Order by document name too so equal dates survive page boundaries.
func (c *Client) GetArchivePage(ctx context.Context, before HistoryPosition, limit int) ([]Moment, error) {
	s, err := c.valid(ctx, "")
	if err != nil {
		return nil, err
	}
	if !ValidID(s.UID) || limit < 1 || limit > 250 {
		return nil, errors.New("invalid Locket archive request")
	}
	parent := "projects/locket-4252a/databases/locket/documents/history/" + s.UID
	prefix := parent + "/entries/"
	query := object{
		"from": []object{{"collectionId": "entries"}},
		"orderBy": []object{
			{"field": object{"fieldPath": "date"}, "direction": "DESCENDING"},
			{"field": object{"fieldPath": "__name__"}, "direction": "DESCENDING"},
		},
		"limit": limit,
	}
	if before.ID != "" {
		if !ValidID(before.ID) || before.Time.IsZero() {
			return nil, errors.New("invalid Locket archive position")
		}
		query["startAt"] = object{"before": false, "values": []object{{"timestampValue": before.Time}, {"referenceValue": prefix + before.ID}}}
	}
	body, err := json.Marshal(object{"structuredQuery": query})
	if err != nil {
		return nil, err
	}
	raw, _, err := c.authorized(ctx, http.MethodPost, "https://firestore.googleapis.com/v1/"+parent+":runQuery", "Bearer", http.Header{"Content-Type": {"application/json"}}, body)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		Document *document
		ReadTime string
		Error    json.RawMessage
	}
	if json.Unmarshal(raw, &rows) != nil || len(rows) == 0 {
		return nil, errors.New("invalid Locket archive response")
	}
	out := make([]Moment, 0, len(rows))
	for _, r := range rows {
		if r.Error != nil {
			return nil, errors.New("Locket archive query failed")
		}
		if r.Document == nil {
			if r.ReadTime != "" {
				continue
			}
			return nil, errors.New("missing Locket archive document")
		}
		f := r.Document.Fields
		m := Moment{
			ID: f["canonical_uid"].String, AuthorUID: f["user"].String, CreatedAt: f["date"].Time,
			Caption: f["caption"].String, ThumbnailURL: f["thumbnail_url"].String, VideoURL: f["video_url"].String,
		}
		pos := HistoryPosition{Time: m.CreatedAt, ID: m.ID}
		if !ValidID(m.ID) || !ValidID(m.AuthorUID) || m.CreatedAt.IsZero() || r.Document.Name != prefix+m.ID || before.ID != "" && pos.Compare(before) >= 0 {
			return nil, errors.New("invalid or out-of-order Locket archive entry")
		}
		if all := f["sent_to_all"].Bool; all == nil || !*all {
			for _, v := range f["recipients"].Array.Values {
				m.Recipients = append(m.Recipients, v.String)
			}
		}
		for _, v := range f["overlays"].Array.Values {
			overlay := v.Map.Fields
			if m.Caption == "" && overlay["overlay_type"].String == "caption" {
				m.Caption = overlay["alt_text"].String
			}
		}
		out = append(out, m)
		before = pos
	}
	return out, nil
}
