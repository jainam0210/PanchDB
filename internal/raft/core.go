package raft

// Core is the consensus state machine of one node.
type Core struct{}

// New builds a follower from its configuration and durable state. It panics if
// either is invalid: the caller validates the configuration, and recovery
// guarantees the rest.
//
// Not implemented yet. It belongs to the consensus lane.
func New(cfg Config, r Restored) *Core {
	panic("raft: New is not implemented yet")
}

// Step handles one event and returns the effects to carry out. It never blocks
// and keeps no reference to the returned Effects. See the package documentation
// for the order the caller must follow.
func (c *Core) Step(ev Event) Effects {
	panic("raft: Step is not implemented yet")
}

// Status returns a copy of the current state. It has no side effects.
func (c *Core) Status() Status {
	panic("raft: Status is not implemented yet")
}
