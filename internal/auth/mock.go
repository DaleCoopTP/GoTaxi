package auth

import (
	"context"

	"github.com/google/uuid"
)

type MockAuthenticator struct{}

func (MockAuthenticator) Authenticate(_ context.Context, token string) (uuid.UUID, error) {
	id, err := uuid.Parse(token)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, ErrUnauthenticated
	}
	return id, nil
}
