// Package media prepares Matrix attachments for Locket.
package media

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/youruser/locketbridge/pkg/locket"
)

const MaxInput = 64 << 20

// Convert uses seekable private files for MP4s whose metadata follows the video.
// Constrain the input demuxer so a playlist cannot request other files or URLs.
func Convert(ctx context.Context, ffmpeg string, data []byte, video bool) (thumb, clip []byte, err error) {
	if len(data) == 0 || len(data) > MaxInput {
		return nil, nil, errors.New("expected a nonempty file up to 64 MiB")
	}
	format := map[string]string{"image/jpeg": "jpeg_pipe", "image/png": "png_pipe", "image/webp": "webp_pipe", "video/mp4": "mov"}[http.DetectContentType(data)]
	if format == "" || video != (format == "mov") {
		return nil, nil, errors.New("expected JPEG, PNG, WebP or MP4 matching the message type")
	}
	if ffmpeg == "" {
		ffmpeg = "ffmpeg"
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	dir, err := os.MkdirTemp("", "locket-media-*")
	if err != nil {
		return nil, nil, err
	}
	defer os.RemoveAll(dir)
	input := filepath.Join(dir, "input")
	if err = os.WriteFile(input, data, 0600); err != nil {
		return nil, nil, err
	}
	run := func(out string, args ...string) ([]byte, error) {
		path := filepath.Join(dir, out)
		flags := []string{"-hide_banner", "-loglevel", "error", "-nostdin", "-protocol_whitelist", "file", "-f", format, "-i", input, "-map_metadata", "-1", "-map", "0:v:0", "-vf", "scale=w='min(iw,1080)':h='min(ih,1080)':force_original_aspect_ratio=decrease:force_divisible_by=2"}
		flags = append(flags, args...)
		cmd := exec.CommandContext(ctx, ffmpeg, append(flags, path)...)
		if err := cmd.Run(); err != nil {
			return nil, errors.New("ffmpeg failed to encode " + out + " (check codecs and input)")
		}
		return os.ReadFile(path)
	}
	thumb, err = run("thumbnail.webp", "-frames:v", "1", "-c:v", "libwebp", "-quality", "85")
	if err != nil || !video {
		return thumb, nil, err
	}
	for _, crf := range []string{"26", "32", "38"} {
		clip, err = run("video"+crf+".mp4", "-map", "0:a:0?", "-c:a", "aac", "-b:a", "96k", "-c:v", "libx265", "-x265-params", "pools=2", "-preset", "fast", "-crf", crf, "-pix_fmt", "yuv420p", "-tag:v", "hvc1", "-movflags", "+faststart", "-fs", "6300000")
		if err != nil {
			return nil, nil, err
		}
		if len(clip) <= locket.MaxVideoBytes {
			return thumb, clip, nil
		}
	}
	return nil, nil, errors.New("video still exceeds 6 MiB after compression")
}
