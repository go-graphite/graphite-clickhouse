package main

import "errors"

var (
	ErrTimestampInvalid       = errors.New("invalid timestamp")
	ErrNoTest                 = errors.New("no test section")
	ErrNoSetDir               = errors.New("dir not set")
	ErrPromChecksNoPrometheus = errors.New("prom_checks set but no [test.prometheus] section")
)
