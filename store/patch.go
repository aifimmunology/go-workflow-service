package store

import (
	"reflect"
	"strings"

	"github.com/aifimmunology/go-interlocutor"
)

// PatchOf converts a struct into a full-record interlocutor.Patch keyed by
// JSON field name, skipping the `id` field and fields tagged `json:"-"`.
// It is how the run engine saves a whole record through Store.Update.
func PatchOf(v any) interlocutor.Patch {
	rv := reflect.Indirect(reflect.ValueOf(v))
	rt := rv.Type()
	p := interlocutor.Patch{}
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		if !f.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		if f.Tag.Get("interlocutor") == "id" {
			continue
		}
		p[name] = rv.Field(i).Interface()
	}
	return p
}
