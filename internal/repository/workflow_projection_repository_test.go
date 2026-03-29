package repository

import "testing"

func TestResolveMonotonicMutation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		exVersion   int64
		exEvent     string
		exPrimary   string
		exSecondary string
		inVersion   int64
		inEvent     string
		inPrimary   string
		inSecondary string
		want        mutationDecision
	}{
		{
			name:        "newer version applies",
			exVersion:   1,
			exEvent:     "evt-1",
			exPrimary:   `{"a":1}`,
			exSecondary: "sender-a",
			inVersion:   2,
			inEvent:     "evt-2",
			inPrimary:   `{"a":2}`,
			inSecondary: "sender-b",
			want:        mutationApply,
		},
		{
			name:        "older version is noop",
			exVersion:   3,
			exEvent:     "evt-3",
			exPrimary:   `{"a":3}`,
			exSecondary: "sender-a",
			inVersion:   2,
			inEvent:     "evt-2",
			inPrimary:   `{"a":2}`,
			inSecondary: "sender-b",
			want:        mutationNoop,
		},
		{
			name:        "same version same event same payload is noop",
			exVersion:   4,
			exEvent:     "evt-4",
			exPrimary:   `{"a":4}`,
			exSecondary: "sender-a",
			inVersion:   4,
			inEvent:     "evt-4",
			inPrimary:   `{"a":4}`,
			inSecondary: "sender-a",
			want:        mutationNoop,
		},
		{
			name:        "same version same event divergent payload applies",
			exVersion:   5,
			exEvent:     "evt-5",
			exPrimary:   `{"a":5}`,
			exSecondary: "sender-a",
			inVersion:   5,
			inEvent:     "evt-5",
			inPrimary:   `{"a":5,"b":1}`,
			inSecondary: "sender-a",
			want:        mutationApply,
		},
		{
			name:        "same version different event conflicts",
			exVersion:   5,
			exEvent:     "evt-5",
			exPrimary:   `{"a":5}`,
			exSecondary: "sender-a",
			inVersion:   5,
			inEvent:     "evt-5b",
			inPrimary:   `{"a":5,"b":1}`,
			inSecondary: "sender-a",
			want:        mutationConflict,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := resolveMonotonicMutation(
				tc.exVersion,
				tc.exEvent,
				tc.exPrimary,
				tc.exSecondary,
				tc.inVersion,
				tc.inEvent,
				tc.inPrimary,
				tc.inSecondary,
			)
			if got != tc.want {
				t.Fatalf("resolveMonotonicMutation() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestParseViewerIDFromProjectionKey(t *testing.T) {
	t.Parallel()

	if got := parseViewerIDFromProjectionKey("workflow:123:viewer:user-42:active"); got != "user-42" {
		t.Fatalf("parseViewerIDFromProjectionKey() = %q, want %q", got, "user-42")
	}
	if got := parseViewerIDFromProjectionKey("workflow:123:milestone:2"); got != "" {
		t.Fatalf("parseViewerIDFromProjectionKey() = %q, want empty", got)
	}
}
