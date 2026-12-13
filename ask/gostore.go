package ask

import gostore "github.com/coenddt/go-store"

// StoreDescriber adapts typed go-store AI schemas to the prompt port.
type StoreDescriber struct{ Store *gostore.Store }

// DescribeForAI implements Describer.
func (d StoreDescriber) DescribeForAI(actx *gostore.Context) (any, error) {
	return d.Store.DescribeForAI(actx)
}
