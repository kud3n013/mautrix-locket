package media

import (
	"bytes"
	"image"
	"image/png"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/youruser/locketbridge/pkg/locket"
)

func TestConvert(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("requires ffmpeg")
	}
	var b bytes.Buffer
	if err := png.Encode(&b, image.NewRGBA(image.Rect(0, 0, 320, 240))); err != nil {
		t.Fatal(err)
	}
	imageData, clip, err := Convert(t.Context(), "ffmpeg", b.Bytes(), false)
	if err != nil || http.DetectContentType(imageData) != "image/webp" || clip != nil {
		t.Fatal("image conversion", err)
	}
	src := filepath.Join(t.TempDir(), "source.mp4")
	if output, err := exec.Command("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=128x128:rate=5", "-t", "1", "-c:v", "mpeg4", src).CombinedOutput(); err != nil {
		t.Fatal(err, string(output))
	}
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	thumb, mp4, err := Convert(t.Context(), "ffmpeg", data, true)
	if err != nil || http.DetectContentType(thumb) != "image/webp" || http.DetectContentType(mp4) != "video/mp4" || len(mp4) > locket.MaxVideoBytes || !bytes.Contains(mp4, []byte("hvc1")) {
		t.Fatal("video conversion", err)
	}
	if _, _, err = Convert(t.Context(), "ffmpeg", []byte("#EXTM3U"), false); err == nil {
		t.Error("allowed playlist")
	}
}
