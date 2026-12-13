package mongodrivers

import "encoding/json"

func indexDirection(value any) (int, bool) {
	number, ok := indexInt64(value)
	if !ok || (number != 1 && number != -1) {
		return 0, false
	}
	return int(number), true
}

func indexInt64(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		return int64(v), v == float64(int64(v))
	case float32:
		return int64(v), v == float32(int64(v))
	case json.Number:
		i, err := v.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func indexInt32(value any) (int32, bool) {
	i, ok := indexInt64(value)
	return int32(i), ok && i == int64(int32(i))
}

func indexNumber(value any) (float64, bool) {
	switch v := value.(type) {
	case int:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}
