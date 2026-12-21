package model

import "time"

type PositionFilter struct {
	From  *time.Time
	To    *time.Time
	Limit int
}
