package model

import (
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"github.com/google/uuid"
)

const DefaultDataClass string = "_unclassified"

// Tags: `json` is the wire name; `gorm` is used by the SQL store (maps and
// slices are stored as JSON columns); `bson` is used by the Mongo store.
// Keep all three in step when adding fields.

// Data holds the input or output of a workflow or task.
type Data struct {
	Id    uuid.UUID `json:"id" bson:"_id" gorm:"primaryKey;type:text" interlocutor:"id"`
	Class string    `json:"class" bson:"class" gorm:"index"`
	D     DataMap   `json:"d" bson:"d" gorm:"serializer:json"`
}

func (d *Data) GetId() string { return d.Id.String() }

func (d *Data) SetId(id string) error {
	u, e := uuid.Parse(id)
	if e != nil {
		return e
	}
	d.Id = u
	return nil
}

// ValidateCreate is called by interlocutor on POST.
func (d *Data) ValidateCreate() error {
	if d.Class == "" {
		d.Class = DefaultDataClass
	}
	if d.D == nil {
		d.D = DataMap{}
	}
	return nil
}

func (d *Data) Merge(dm DataMap) {
	if d.D == nil {
		d.D = DataMap{}
	}
	d.D.Merge(dm)
}

// Update deep-merges the given data into d.
func (d *Data) Update(a any) error {
	switch t := a.(type) {
	case *Data:
		d.updateFromDataMap(t.D)
	case Data:
		d.updateFromDataMap(t.D)
	case *DataMap:
		d.updateFromDataMap(*t)
	case DataMap:
		d.updateFromDataMap(t)
	default:
		return fmt.Errorf("cannot update workflow data from a %T", a)
	}
	return nil
}

func (d *Data) updateFromDataMap(dm DataMap) {
	if d.D == nil {
		d.D = DataMap{}
	}
	d.D = deepMerge(d.D, dm)
}

func (d *Data) Add(m map[string]string) {
	if d.D == nil {
		d.D = DataMap{}
	}
	d.D.Add(m)
}

func (d *Data) Get(key string, target any) error {
	if d.D == nil {
		return fmt.Errorf("no data input value named %s", key)
	}
	return d.D.Get(key, target)
}

// NB: keys are overwritten when types don't match (e.g. foo was a string and
// the new value is a slice: foo is now a slice). Zero values, nil UUIDs and
// zero timestamps in src are ignored.
func deepMerge(dst, src map[string]any) map[string]any {
	for k, v := range src {
		if v == nil || reflect.ValueOf(v).IsZero() {
			continue
		}
		if vs, ok := v.(string); ok {
			if vs == uuid.Nil.String() {
				continue
			} else if t, e := time.Parse(time.RFC3339, vs); e == nil && t.IsZero() {
				continue
			}
		}
		if vMap, ok := v.(map[string]any); ok {
			if dstMap, ok := dst[k].(map[string]any); ok {
				dst[k] = deepMerge(dstMap, vMap)
			} else {
				dst[k] = v
			}
		} else if vsl, ok := v.([]any); ok {
			if dstsl, ok := dst[k].([]any); ok {
				seen := make(map[any]struct{})
				for _, item := range dstsl {
					seen[item] = struct{}{}
				}
				for _, item := range vsl {
					if _, has := seen[item]; !has {
						dstsl = append(dstsl, item)
					}
				}
				dst[k] = dstsl
			} else {
				dst[k] = v
			}
		} else {
			dst[k] = v
		}
	}
	return dst
}

type DataMap map[string]any

func (w DataMap) Add(m map[string]string) {
	for k, v := range m {
		w[k] = v
	}
}

func (w DataMap) Merge(m DataMap) {
	for k, v := range m {
		w[k] = v
	}
}

// Get copies the value at key into target (a pointer), converting through JSON.
func (w DataMap) Get(key string, target any) error {
	v, has := w[key]
	if !has {
		return fmt.Errorf("no data input value named %s", key)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, target)
}
