//go:build !postgres

package main

import "errors"

func openBackend(root string, tenants, limit int) (backend, error) {
	if root == "@postgres" {
		return nil, errors.New("PostgreSQL requires the postgres build tag")
	}
	return newService(root, tenants, limit)
}

func (*service) concurrency() int { return workers }
