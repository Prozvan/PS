package storage

import "errors"

var (
	ErrInvalidArgument = errors.New("neveljaven argument")
	ErrUserNotFound    = errors.New("uporabnik ne obstaja")
)
