package protocol

import "strconv"

// Options holds the standard NPP-User v3 launch arguments passed by NekoDrop.
type Options struct {
	Address    string
	DeviceName string
	Folder     string
	Prefix     int
	DataFolder string
}

// ParseArgs parses NPP-User v3 CLI flags, safely ignoring unknown flags.
func ParseArgs(args []string) Options {
	var opts Options
	for i := 0; i < len(args); i++ {
		arg := args[i]
		nextVal := func() (string, bool) {
			if i+1 < len(args) {
				i++
				return args[i], true
			}
			return "", false
		}
		switch arg {
		case "--address":
			if v, ok := nextVal(); ok {
				opts.Address = v
			}
		case "--name":
			if v, ok := nextVal(); ok {
				opts.DeviceName = v
			}
		case "--folder":
			if v, ok := nextVal(); ok {
				opts.Folder = v
			}
		case "--prefix":
			if v, ok := nextVal(); ok {
				if p, err := strconv.Atoi(v); err == nil {
					opts.Prefix = p
				}
			}
		case "--data":
			if v, ok := nextVal(); ok {
				opts.DataFolder = v
			}
		default:
			// Ignore unknown flags safely.
		}
	}
	return opts
}
