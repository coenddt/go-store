package gostore

// ResourceContentPath returns the core content-addressed object key.
func ResourceContentPath(sha1 string) (string, error) {
	arg, err := rawCFor(sha1)
	if err != nil {
		return "", err
	}
	defer freeCArg(arg)
	var out string
	if err := callFFIInto(rcoreResourceContentPath(arg), &out); err != nil {
		return "", err
	}
	return out, nil
}

// ResourceIsExternalURL reports whether reference is http(s) or a data URL.
func ResourceIsExternalURL(reference string) (bool, error) {
	arg, err := rawCFor(reference)
	if err != nil {
		return false, err
	}
	defer freeCArg(arg)
	var out bool
	if err := callFFIInto(rcoreResourceIsExternalURL(arg), &out); err != nil {
		return false, err
	}
	return out, nil
}

// ResourceComposeURL composes a resource URL using the core configuration
// contract. Signing is host-side and must be merged into cfg["query"] first.
func ResourceComposeURL(reference string, cfg map[string]any) (string, error) {
	ref, err := rawCFor(reference)
	if err != nil {
		return "", err
	}
	defer freeCArg(ref)
	config, err := cArgFor(cfg)
	if err != nil {
		return "", err
	}
	defer freeCArg(config)
	var out string
	if err := callFFIInto(rcoreResourceComposeURL(ref, config), &out); err != nil {
		return "", err
	}
	return out, nil
}
