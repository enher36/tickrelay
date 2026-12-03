package exchange

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/enher36/tickrelay/internal/model"
)

// Number decodes the numeric strings used by exchanges as well as JSON numbers.
// Optional null and empty values decode to zero.
type Number float64

func (n *Number) UnmarshalJSON(raw []byte) error {
	text, err := numericText(raw)
	if err != nil {
		return err
	}
	if text == "" {
		*n = 0
		return nil
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(value, 0) || math.IsNaN(value) {
		return fmt.Errorf("invalid upstream number %q", text)
	}
	*n = Number(value)
	return nil
}

// Integer preserves sequence IDs and timestamps without a floating-point conversion.
type Integer int64

func (n *Integer) UnmarshalJSON(raw []byte) error {
	text, err := numericText(raw)
	if err != nil {
		return err
	}
	if text == "" {
		*n = 0
		return nil
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return err
	}
	*n = Integer(value)
	return nil
}

func numericText(raw []byte) (string, error) {
	if string(raw) == "null" {
		return "", nil
	}
	if len(raw) > 0 && raw[0] == '"' {
		var text string
		err := json.Unmarshal(raw, &text)
		return text, err
	}
	return string(raw), nil
}

func DecodeLevels(rows [][]Number) ([]model.PriceLevel, error) {
	levels := make([]model.PriceLevel, 0, len(rows))
	for _, row := range rows {
		if len(row) < 2 || row[0] <= 0 || row[1] < 0 {
			return nil, fmt.Errorf("invalid upstream price level %v", row)
		}
		levels = append(levels, model.PriceLevel{Price: float64(row[0]), Size: float64(row[1])})
	}
	return levels, nil
}

func TrimDepth(levels []model.PriceLevel, depth int) []model.PriceLevel {
	if depth > 0 && len(levels) > depth {
		return levels[:depth:depth]
	}
	return levels
}

// DecodeCandle decodes the common array prefix [time, open, high, low, close, volume].
// closedIndex < 0 derives closure from the candle end and the observation time.
func DecodeCandle(row []json.RawMessage, candle model.Kline, quoteIndex, closedIndex int, observedAt int64) (model.Kline, error) {
	if len(row) <= max(5, quoteIndex, closedIndex) {
		return model.Kline{}, fmt.Errorf("incomplete upstream candle (%d fields)", len(row))
	}
	var start Integer
	if err := json.Unmarshal(row[0], &start); err != nil {
		return model.Kline{}, err
	}
	width := model.IntervalDuration(candle.Interval).Milliseconds()
	if width <= 0 || start <= 0 || int64(start) > math.MaxInt64-width {
		return model.Kline{}, fmt.Errorf("invalid upstream candle start or interval")
	}
	candle.OpenTime = int64(start)
	candle.CloseTime = candle.OpenTime + width - 1
	fields := []*float64{&candle.Open, &candle.High, &candle.Low, &candle.Close, &candle.Volume, &candle.QuoteVolume}
	indexes := []int{1, 2, 3, 4, 5, quoteIndex}
	for i, index := range indexes {
		var value Number
		if err := json.Unmarshal(row[index], &value); err != nil {
			return model.Kline{}, err
		}
		*fields[i] = float64(value)
	}
	if closedIndex >= 0 {
		var flag Integer
		if err := json.Unmarshal(row[closedIndex], &flag); err != nil {
			return model.Kline{}, err
		}
		candle.Closed = flag == 1
	} else {
		candle.Closed = observedAt > candle.CloseTime
	}
	return candle, nil
}

// ChangePercent returns the percentage-point change from the 24-hour open.
func ChangePercent(last, open float64) float64 {
	if open == 0 {
		return 0
	}
	change := (last/open - 1) * 100
	if math.IsNaN(change) || math.IsInf(change, 0) {
		return 0
	}
	return change
}

func TimestampOrNow(value int64) int64 {
	if value > 0 {
		return value
	}
	return time.Now().UnixMilli()
}
