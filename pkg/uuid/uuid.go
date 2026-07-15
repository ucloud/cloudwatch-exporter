package uuid

import "github.com/hashicorp/go-uuid"

func UUID() string {
	u, _ := uuid.GenerateUUID()
	return u
}
