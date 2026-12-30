package crud

import (
	"fmt"
)

// UnflattenRows can be used to convert received tuples to objects.
func UnflattenRows(tuples []any, format []any) ([]MapObject, error) {
	var (
		ok        bool
		fieldName string
		fieldInfo map[any]any
	)

	objects := []MapObject{}

	for _, tuple := range tuples {
		fields, isArray := tuple.([]any)
		if !isArray {
			return nil, fmt.Errorf("unexpected space format: got a tuple of type %T", tuple)
		}
		if len(fields) > len(format) {
			return nil, fmt.Errorf("unexpected space format: a tuple has %d fields, "+
				"but the format has only %d", len(fields), len(format))
		}

		object := make(map[string]any)
		for fieldIdx, field := range fields {
			if fieldInfo, ok = format[fieldIdx].(map[any]any); !ok {
				return nil, fmt.Errorf("unexpected space format: a format of the field %d is %T",
					fieldIdx, format[fieldIdx])
			}

			if fieldName, ok = fieldInfo["name"].(string); !ok {
				return nil, fmt.Errorf("unexpected space format: a name of the field %d is %T",
					fieldIdx, fieldInfo["name"])
			}

			object[fieldName] = field
		}

		objects = append(objects, object)
	}

	return objects, nil
}
