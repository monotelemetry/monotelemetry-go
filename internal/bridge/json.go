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

func ErrorText(err error) any {
	defer func() {
		if recover() != nil {
			Warn("could not format an error")
		}
	}()
	return err.Error()
}

func Marshal(value any) (data []byte, err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("field formatter panicked")
		}
	}()
	return jsonv2.Marshal(value, jsonv1.DefaultOptionsV1(), finiteNumbers)
}

func EncodeFields(sink string, fields map[string]any) map[string]any {
	encoded := make(map[string]any, len(fields))
	for name, value := range fields {
		data, err := Marshal(value)
		if err != nil {
			Warn(sink + " field JSON encoding failed, using null")
			encoded[name] = nil
			continue
		}
		encoded[name] = json.RawMessage(data)
	}
	return encoded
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
