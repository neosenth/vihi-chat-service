package s3

import "testing"

func TestGetExtensionFallsBackToWebMContentType(t *testing.T) {
	t.Parallel()

	if got := getExtension("", "video/webm"); got != ".webm" {
		t.Fatalf("expected .webm fallback, got %q", got)
	}
}
