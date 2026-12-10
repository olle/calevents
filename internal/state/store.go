package state

// FileStore persists state to a JSON file on disk.
type FileStore struct {
	Path string
}

// Load reads the state file. The bool reports whether the file existed.
func (f FileStore) Load() (*State, bool, error) {
	return Load(f.Path)
}

// Save atomically writes the state to the file.
func (f FileStore) Save(s *State) error {
	return Save(f.Path, s)
}
