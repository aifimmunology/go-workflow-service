package model

import "time"

// Audit records who created and last changed a record. The service does not
// stamp it for you on CRUD calls; the run engine sets it (see Set / Update).
type Audit struct {
	Added          time.Time `json:"added"`
	AddedUser      string    `json:"addedUser"`
	LastModified   time.Time `json:"lastModified"`
	LastModifiedBy string    `json:"lastModifiedBy"`
	Version        int       `json:"version"`
}

// Set stamps creation (first call only) and modification.
func (a *Audit) Set(by string, with ...Audit) {
	if a.Added.IsZero() {
		a.Added = time.Now()
		a.AddedUser = by
	}
	a.Update(by, with...)
}

// Update stamps a modification, optionally carrying creation info over from
// a previous Audit.
func (a *Audit) Update(by string, with ...Audit) {
	a.LastModified = time.Now()
	a.LastModifiedBy = by
	a.Version++
	if len(with) > 0 {
		a.Added = with[0].Added
		a.AddedUser = with[0].AddedUser
	}
}
