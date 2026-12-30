package datetime

import (
	"bytes"
	"fmt"
	"reflect"
	"strings"

	"github.com/vmihailenco/msgpack/v5"
)

const interval_extId = 6

const (
	fieldYear   = 0
	fieldMonth  = 1
	fieldWeek   = 2
	fieldDay    = 3
	fieldHour   = 4
	fieldMin    = 5
	fieldSec    = 6
	fieldNSec   = 7
	fieldAdjust = 8
)

// Interval type is GoLang implementation of Tarantool intervals.
//
//go:generate go tool gentypes -ext-code 6 Interval
type Interval struct {
	Year   int64
	Month  int64
	Week   int64
	Day    int64
	Hour   int64
	Min    int64
	Sec    int64
	Nsec   int64
	Adjust Adjust
}

// maxIntervalSize is the maximum size of an encoded interval. An interval from
// Tarantool takes at most 91 bytes: a number of fields and 9 pairs of a field type
// and a value. The rest is reserved for new fields.
const maxIntervalSize = 1024

func (ival Interval) countNonZeroFields(adjust int64) int {
	count := 0

	for _, field := range []int64{
		ival.Year, ival.Month, ival.Week, ival.Day, ival.Hour,
		ival.Min, ival.Sec, ival.Nsec, adjust,
	} {
		if field != 0 {
			count++
		}
	}

	return count
}

// We use int64 for every field to avoid changes in the future, see:
// https://github.com/tarantool/tarantool/blob/943ce3caf8401510ced4f074bca7006c3d73f9b3/src/lib/core/datetime.h#L106

// Add creates a new Interval as addition of intervals.
func (ival Interval) Add(add Interval) Interval {
	ival.Year += add.Year
	ival.Month += add.Month
	ival.Week += add.Week
	ival.Day += add.Day
	ival.Hour += add.Hour
	ival.Min += add.Min
	ival.Sec += add.Sec
	ival.Nsec += add.Nsec

	return ival
}

// Sub creates a new Interval as subtraction of intervals.
func (ival Interval) Sub(sub Interval) Interval {
	ival.Year -= sub.Year
	ival.Month -= sub.Month
	ival.Week -= sub.Week
	ival.Day -= sub.Day
	ival.Hour -= sub.Hour
	ival.Min -= sub.Min
	ival.Sec -= sub.Sec
	ival.Nsec -= sub.Nsec

	return ival
}

// MarshalMsgpack implements a custom msgpack marshaler.
func (ival Interval) MarshalMsgpack() ([]byte, error) {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)

	if err := ival.MarshalMsgpackTo(enc); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// MarshalMsgpackTo implements a custom msgpack marshaler.
func (ival Interval) MarshalMsgpackTo(e *msgpack.Encoder) error {
	// Check the adjust before encoding anything to avoid a partially
	// encoded interval.
	adjust, err := ival.Adjust.toDt()
	if err != nil {
		return err
	}

	var fieldNum = uint64(ival.countNonZeroFields(adjust))
	if err := e.EncodeUint(fieldNum); err != nil {
		return err
	}

	if err := encodeIntervalValue(e, fieldYear, ival.Year); err != nil {
		return err
	}
	if err := encodeIntervalValue(e, fieldMonth, ival.Month); err != nil {
		return err
	}
	if err := encodeIntervalValue(e, fieldWeek, ival.Week); err != nil {
		return err
	}
	if err := encodeIntervalValue(e, fieldDay, ival.Day); err != nil {
		return err
	}
	if err := encodeIntervalValue(e, fieldHour, ival.Hour); err != nil {
		return err
	}
	if err := encodeIntervalValue(e, fieldMin, ival.Min); err != nil {
		return err
	}
	if err := encodeIntervalValue(e, fieldSec, ival.Sec); err != nil {
		return err
	}
	if err := encodeIntervalValue(e, fieldNSec, ival.Nsec); err != nil {
		return err
	}
	if err := encodeIntervalValue(e, fieldAdjust, adjust); err != nil {
		return err
	}

	return nil
}

// UnmarshalMsgpackFrom implements a custom msgpack unmarshaler.
//
// The receiver is left unchanged if an error occurs.
func (ival *Interval) UnmarshalMsgpackFrom(d *msgpack.Decoder) error {
	fieldNum, err := d.DecodeUint()
	if err != nil {
		return err
	}

	// Decode into a local value to avoid a partially decoded receiver on
	// error.
	var res Interval
	res.Adjust = dtToAdjust[int64(NoneAdjust)]

	for i := 0; i < int(fieldNum); i++ {
		var fieldType uint
		if fieldType, err = d.DecodeUint(); err != nil {
			return err
		}

		var fieldVal int64
		if fieldVal, err = d.DecodeInt64(); err != nil {
			return err
		}

		switch fieldType {
		case fieldYear:
			res.Year = fieldVal
		case fieldMonth:
			res.Month = fieldVal
		case fieldWeek:
			res.Week = fieldVal
		case fieldDay:
			res.Day = fieldVal
		case fieldHour:
			res.Hour = fieldVal
		case fieldMin:
			res.Min = fieldVal
		case fieldSec:
			res.Sec = fieldVal
		case fieldNSec:
			res.Nsec = fieldVal
		case fieldAdjust:
			if res.Adjust, err = adjustFromDt(fieldVal); err != nil {
				return err
			}
		}
	}

	*ival = res

	return nil
}

// UnmarshalMsgpack implements a custom msgpack unmarshaler.
func (ival *Interval) UnmarshalMsgpack(data []byte) error {
	dec := msgpack.GetDecoder()
	defer msgpack.PutDecoder(dec)

	dec.Reset(bytes.NewReader(data))
	return ival.UnmarshalMsgpackFrom(dec)
}

func encodeIntervalValue(e *msgpack.Encoder, typ uint64, value int64) error {
	if value == 0 {
		return nil
	}

	err := e.EncodeUint(typ)
	if err != nil {
		return err
	}

	switch {
	case value > 0:
		return e.EncodeUint(uint64(value))
	default:
		return e.EncodeInt(value)
	}
}

func encodeInterval(e *msgpack.Encoder, v reflect.Value) (err error) {
	val := v.Interface().(Interval)
	return val.MarshalMsgpackTo(e)
}

// decodeInterval decodes an interval from exactly extLen bytes. The number of
// fields in the payload must not affect decoding of the values that follow.
func decodeInterval(d *msgpack.Decoder, v reflect.Value, extLen int) error {
	if extLen > maxIntervalSize {
		return fmt.Errorf("msgpack: invalid interval length: got %d, wanted at most %d",
			extLen, maxIntervalSize)
	}

	data := make([]byte, extLen)
	if err := d.ReadFull(data); err != nil {
		return fmt.Errorf("msgpack: can't read bytes on interval decode: %w", err)
	}

	val := Interval{}
	if err := val.UnmarshalMsgpack(data); err != nil {
		return err
	}

	v.Set(reflect.ValueOf(val))
	return nil
}

// Returns a human-readable string representation of the interval.
var intervalFields = [8]struct {
	sing string
	plur string
}{
	{"year", "years"},
	{"month", "months"},
	{"week", "weeks"},
	{"day", "days"},
	{"hour", "hours"},
	{"minute", "minutes"},
	{"second", "seconds"},
	{"nanosecond", "nanoseconds"},
}

func (ival Interval) String() string {
	values := [8]int64{
		ival.Year,
		ival.Month,
		ival.Week,
		ival.Day,
		ival.Hour,
		ival.Min,
		ival.Sec,
		ival.Nsec,
	}

	parts := make([]string, 0, 8)
	first := true
	hasNonZero := false

	for i, field := range intervalFields {
		value := values[i]
		if value == 0 {
			continue
		}

		hasNonZero = true
		var sign string
		var absValue int64

		if value < 0 {
			sign = "-"
			absValue = -value
		} else {
			if first {
				sign = "+"
			}
			absValue = value
		}

		unit := field.plur
		if absValue == 1 {
			unit = field.sing
		}

		parts = append(parts, fmt.Sprintf("%s%d %s", sign, absValue, unit))
		first = false
	}

	if !hasNonZero {
		return "0 seconds"
	}

	return strings.Join(parts, ", ")
}

func init() {
	msgpack.RegisterExtEncoder(interval_extId, Interval{},
		func(e *msgpack.Encoder, v reflect.Value) (ret []byte, err error) {
			var b bytes.Buffer

			enc := msgpack.NewEncoder(&b)
			if err = encodeInterval(enc, v); err == nil {
				ret = b.Bytes()
			}

			return
		})
	msgpack.RegisterExtDecoder(interval_extId, Interval{}, decodeInterval)
}
