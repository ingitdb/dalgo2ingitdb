package dalgo2ingitdb

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/dal-go/dalgo/dbschema"
)

func TestJSONLParserPreservesLegacyValues(t *testing.T) {
	input := `{"$id":"record","name":"first","name":"last","number":9007199254740993,"items":null}`
	var expected map[string]any
	if err := json.Unmarshal([]byte(input), &expected); err != nil {
		t.Fatal(err)
	}
	delete(expected, "$id")
	records, err := ParseBatchJSONL(strings.NewReader(input + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0].Key != "record" || !reflect.DeepEqual(records[0].Data, expected) {
		t.Fatalf("records = %+v, want legacy data %#v", records, expected)
	}
	if _, err := ParseBatchJSONL(strings.NewReader(input + " {}")); err == nil {
		t.Fatal("accepted trailing JSON document on the same JSONL line")
	}
}

func TestSchemaDefaultJSONPreservesLegacyBytes(t *testing.T) {
	for _, value := range []any{nil, []byte(nil), []byte{}, []byte{0, 255}, "<value>&", int64(9007199254740993), false} {
		want, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		definition, err := ExportCollectionDefinition(dbschema.CollectionDef{
			Name: "compatibility", Fields: []dbschema.FieldDef{{Name: "value", Type: dbschema.String, Default: dbschema.DefaultLiteral{Value: value}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := definition.SourceSchema.Fields[0].DefaultJSON; got != string(want) {
			t.Fatalf("default JSON = %s, legacy = %s", got, want)
		}
	}
}
