package cost

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCalculate(t *testing.T) {
	t.Parallel()
	table := Table{"m": {InputPerMillion: 2.00, OutputPerMillion: 8.00}}

	tests := []struct {
		name      string
		model     string
		in, out   int
		wantUSD   float64
		wantKnown bool
	}{
		{"one million each way", "m", 1_000_000, 1_000_000, 10.00, true},
		// 1000 in = $0.002, 500 out = $0.004
		{"typical call", "m", 1000, 500, 0.006, true},
		{"zero tokens", "m", 0, 0, 0, true},
		// 1 input token = $0.000002, which rounds to 0.000002 (6 places)
		{"tiny call keeps 6 decimals", "m", 1, 0, 0.000002, true},
		{"unknown model costs 0", "nope", 1000, 1000, 0, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := table.Calculate(tc.model, tc.in, tc.out)
			require.Equal(t, tc.wantKnown, ok)
			// InDelta, not Equal: floating-point arithmetic is not exact.
			require.InDelta(t, tc.wantUSD, got, 1e-9)
		})
	}
}

func TestParseTable(t *testing.T) {
	t.Parallel()

	got, err := ParseTable(DefaultTable(), "gpt-x:0.15:0.60, small:1:2")
	require.NoError(t, err)
	require.Equal(t, Price{0.15, 0.60}, got["gpt-x"], "new model added")
	require.Equal(t, Price{1, 2}, got["small"], "existing model overridden")
	require.Equal(t, DefaultTable()["large"], got["large"], "others kept")

	_, err = ParseTable(nil, "broken")
	require.ErrorContains(t, err, "must look like")
	_, err = ParseTable(nil, "m:-1:2")
	require.ErrorContains(t, err, "non-negative")
}
