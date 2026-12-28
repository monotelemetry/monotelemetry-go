package bridge

import (
	"encoding"
	"encoding/json"
	"errors"
	"math"
	"reflect"

	jsonv2 "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
	jsonv1 "github.com/go-json-experiment/json/v1"
)

func Marshal(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	invalid, ok := err.(*json.UnsupportedValueError)
	if !ok || (invalid.Value.Kind() != reflect.Float32 && invalid.Value.Kind() != reflect.Float64) {
		return data, err
	}
	return jsonv2.Marshal(value, jsonv1.DefaultOptionsV1(), finiteNumbers)
}

var finiteNumbers = jsonv2.WithMarshalers(jsonv2.MarshalToFunc(func(enc *jsontext.Encoder, value any) error {
	switch n := value.(type) {
	case *json.Number:
		data, err := json.Marshal(n)
		if err != nil {
			return err
		}
		return enc.WriteValue(data)
	case json.Marshaler, encoding.TextMarshaler:
		return errors.ErrUnsupported
	}
	v := reflect.ValueOf(value).Elem()
	if v.Kind() == reflect.Float32 || v.Kind() == reflect.Float64 {
		if f := v.Float(); math.IsNaN(f) || math.IsInf(f, 0) {
			return enc.WriteToken(jsontext.Null)
		}
	}
	return errors.ErrUnsupported
}))
