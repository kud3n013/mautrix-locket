package locket

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"
)

func TestArchivePage(t *testing.T) {
	const path = "projects/locket-4252a/databases/locket/documents/history/me"
	const stamp = "2026-01-02T03:04:05.123456Z"
	at, _ := time.Parse(time.RFC3339Nano, stamp)
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/"+path+":runQuery" || r.Header.Get("Authorization") != "Bearer current" {
			t.Error("wrong account query")
		}
		var body struct {
			StructuredQuery struct {
				Limit   int
				OrderBy []struct {
					Field     struct{ FieldPath string }
					Direction string
				}
				StartAt struct {
					Before bool
					Values []struct{ TimestampValue, ReferenceValue string }
				}
			}
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		q := body.StructuredQuery
		if q.Limit != 2 || len(q.OrderBy) != 2 || q.OrderBy[0].Field.FieldPath != "date" || q.OrderBy[1].Field.FieldPath != "__name__" || q.OrderBy[1].Direction != "DESCENDING" || q.StartAt.Before || len(q.StartAt.Values) != 2 || q.StartAt.Values[0].TimestampValue != stamp || q.StartAt.Values[1].ReferenceValue != path+"/entries/b" {
			t.Error("wrong archive cursor")
		}
		fmt.Fprintf(w, `[{"document":{"name":"%s/entries/a","fields":{"canonical_uid":{"stringValue":"a"},"user":{"stringValue":"ann"},"date":{"timestampValue":%q},"video_url":{"stringValue":"video"},"thumbnail_url":{"stringValue":"image"},"overlays":{"arrayValue":{"values":[{"mapValue":{"fields":{"overlay_type":{"stringValue":"caption"},"alt_text":{"stringValue":"a caption"}}}}]}}}}}]`, path, stamp)
	})
	page, err := c.GetArchivePage(t.Context(), HistoryPosition{Time: at, ID: "b"}, 2)
	if err != nil || len(page) != 1 || page[0].Caption != "a caption" || page[0].AuthorUID != "ann" || page[0].VideoURL != "video" || page[0].ThumbnailURL != "image" || !page[0].CreatedAt.Equal(at) {
		t.Fatal(page, err)
	}
}
func TestArchiveRejectsInvalidPage(t *testing.T) {
	for _, raw := range []string{`[]`, `[{}]`, `[{"error":{"code":403}}]`, `[{"document":{"name":"projects/locket-4252a/databases/locket/documents/history/other/entries/a","fields":{"canonical_uid":{"stringValue":"a"},"user":{"stringValue":"ann"},"date":{"timestampValue":"2026-01-02T03:04:05Z"}}}}]`} {
		c := testClient(t, func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, raw) })
		if _, err := c.GetArchivePage(t.Context(), HistoryPosition{}, 25); err == nil {
			t.Fatal("accepted invalid page")
		}
	}
}
