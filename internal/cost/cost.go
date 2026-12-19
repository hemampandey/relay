// Package cost turns token counts into money.
package cost

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Price is what one model charges, in US dollars per 1 million tokens.
// Providers price input (prompt) and output (completion) tokens separately,
// and output is usually several times more expensive.
type Price struct {
	InputPerMillion  float64
	OutputPerMillion float64
}

// Table maps a model name to its price.
type Table map[string]Price

// DefaultTable prices the mock LLM's models. These numbers are made up
// (they only need to be non-zero so cost tracking is visible in demos).
// Real provider prices change often, so they are never hard-coded here:
// supply them with RELAY_PRICES instead (see ParseTable).
func DefaultTable() Table {
	return Table{
		"small": {InputPerMillion: 0.10, OutputPerMillion: 0.40},
		"large": {InputPerMillion: 2.00, OutputPerMillion: 8.00},
	}
}

// Calculate returns the cost of one call, rounded to 6 decimal places (a
// millionth of a dollar), which matches the cost_usd NUMERIC(12,6) column.
// ok is false if the model has no price, in which case the cost is 0.
func (t Table) Calculate(model string, tokensIn, tokensOut int) (usd float64, ok bool) {
	p, ok := t[model]
	if !ok {
		return 0, false
	}
	raw := float64(tokensIn)*p.InputPerMillion/1e6 + float64(tokensOut)*p.OutputPerMillion/1e6
	return math.Round(raw*1e6) / 1e6, true
}

// ParseTable reads prices in the form "model:input:output,model:input:output",
// e.g. "gpt-x:0.15:0.60", and adds them to (or overrides entries in) base.
func ParseTable(base Table, s string) (Table, error) {
	out := Table{}
	for k, v := range base {
		out[k] = v // copy, so the caller's map is never modified
	}
	if strings.TrimSpace(s) == "" {
		return out, nil
	}
	for _, entry := range strings.Split(s, ",") {
		parts := strings.Split(strings.TrimSpace(entry), ":")
		if len(parts) != 3 || parts[0] == "" {
			return nil, fmt.Errorf("price %q must look like model:input_per_million:output_per_million", entry)
		}
		in, errIn := strconv.ParseFloat(parts[1], 64)
		outPrice, errOut := strconv.ParseFloat(parts[2], 64)
		if errIn != nil || errOut != nil || in < 0 || outPrice < 0 {
			return nil, fmt.Errorf("price %q must use non-negative numbers", entry)
		}
		out[parts[0]] = Price{InputPerMillion: in, OutputPerMillion: outPrice}
	}
	return out, nil
}
