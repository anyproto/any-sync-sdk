package spaceimpl

// stopper is what a space's attachment holds of a watcher: a blocking
// stop that signals shutdown and waits for the watcher's goroutines.
type stopper interface {
	stop()
}
