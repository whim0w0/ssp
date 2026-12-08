package main

import (
	"errors"
	"log"
	"os"
	"strconv"
)

// main dispatches the interactive client and the two remote helper modes.
func main() {
	var err error
	switch {
	case len(os.Args) > 1 && os.Args[1] == "server":
		err = serveRemote()
	case len(os.Args) > 1 && os.Args[1] == "pipe-client":
		if len(os.Args) != 3 {
			err = errors.New("usage: ssp pipe-client PORT")
		} else {
			var port int
			port, err = strconv.Atoi(os.Args[2])
			if err == nil && (port < 1 || port > 65535) {
				err = errors.New("pipe-client port must be between 1 and 65535")
			}
			if err == nil {
				err = servePipeClient(port)
			}
		}
	case len(os.Args) > 1 && os.Args[1] == "mux-server":
		if len(os.Args) != 3 {
			err = errors.New("usage: ssp mux-server PORT")
		} else {
			var port int
			port, err = strconv.Atoi(os.Args[2])
			if err == nil && (port < 1 || port > 65535) {
				err = errors.New("mux-server port must be between 1 and 65535")
			}
			if err == nil {
				err = serveMuxServer(port)
			}
		}
	default:
		err = runClient(os.Args[1:])
	}
	if err != nil {
		log.Fatal(err)
	}
}
