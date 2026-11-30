package remotegitregistry

import (
	"net/http"
	"strconv"
	"strings"
)

func selectByteRange(r *http.Request, kind Kind, size int64) (ByteRange, bool) {
	head := r.Method == http.MethodHead
	values := r.Header.Values("Range")
	if len(values) == 0 {
		return ByteRange{Length: size, Head: head}, true
	}
	// HEAD always describes the whole object. Manifest reads are verified whole.
	if len(values) != 1 || head || kind != Blob || len(values[0]) > 48 {
		return ByteRange{}, false
	}
	value, bytesUnit := strings.CutPrefix(values[0], "bytes=")
	first, last, hasEnd := strings.Cut(value, "-")
	if !bytesUnit || !hasEnd {
		return ByteRange{}, false
	}
	if first == "" {
		length, valid := parseRangeNumber(last)
		if !valid || length == 0 {
			return ByteRange{}, false
		}
		length = min(length, size)
		return ByteRange{Offset: size - length, Length: length, Partial: true}, true
	}
	start, valid := parseRangeNumber(first)
	if !valid || start >= size {
		return ByteRange{}, false
	}
	end := size - 1
	if last != "" {
		requestedEnd, valid := parseRangeNumber(last)
		if !valid || requestedEnd < start {
			return ByteRange{}, false
		}
		end = min(end, requestedEnd)
	}
	return ByteRange{Offset: start, Length: end - start + 1, Partial: true}, true
}

func parseRangeNumber(value string) (int64, bool) {
	// ParseInt also accepts signed values. A range can only contain decimal digits.
	if value == "" || strings.Trim(value, "0123456789") != "" {
		return 0, false
	}
	number, err := strconv.ParseInt(value, 10, 64)
	return number, err == nil
}

func (selected ByteRange) contentRange(size int64) string {
	return "bytes " + strconv.FormatInt(selected.Offset, 10) + "-" +
		strconv.FormatInt(selected.Offset+selected.Length-1, 10) + "/" + strconv.FormatInt(size, 10)
}
