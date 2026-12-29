//go:build unix

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
)

// forward passes connections on. In a cluster, a guest reaches the ledger at a
// port of its pod's own loopback, which awman lets it reach, and this takes
// each connection from there to the ledger's Service. It adds and repeats
// nothing: when either side closes, so does the other.
//
// Usage: chaosdemo forward -listen ADDRESS -to ADDRESS
func forward(args []string) error {
	flags := flag.NewFlagSet("forward", flag.ContinueOnError)
	listen := flags.String("listen", "", "the address to listen on")
	to := flags.String("to", "", "the address to connect to")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *listen == "" || *to == "" {
		return errors.New("forward needs -listen and -to")
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	fmt.Println("forwarding", ln.Addr(), "to", *to)
	for {
		from, err := ln.Accept()
		if err != nil {
			return err
		}
		go func() {
			defer from.Close()
			there, err := net.Dial("tcp", *to)
			if err != nil {
				return
			}
			defer there.Close()
			done := make(chan struct{}, 2)
			for _, pair := range [][2]net.Conn{{there, from}, {from, there}} {
				go func() {
					_, _ = io.Copy(pair[0], pair[1])
					done <- struct{}{}
				}()
			}
			<-done
		}()
	}
}
