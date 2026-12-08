package topic

type Partition struct {
	ID int
}

func NewPartition(id int) *Partition {
	return &Partition{
		ID: id,
	}
}
