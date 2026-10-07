package braintree

import "github.com/bruin-data/ingestr/internal/registry"

func init() {
	registry.RegisterSource(
		[]string{"braintree"},
		func() interface{} { return NewBraintreeSource() },
	)
}
