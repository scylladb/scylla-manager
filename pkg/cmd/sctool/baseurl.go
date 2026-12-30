// Copyright (C) 2017 ScyllaDB

package main

import (
	"net"
	"net/url"
)

// baseURL returns Scylla Manager base URL based on config.
func baseURL(http, https string) string {
	const ipv4Localhost, ipv6Localhost = "127.0.0.1", "::1"

	var addr, scheme string
	if http != "" {
		addr, scheme = http, "http"
	} else {
		addr, scheme = https, "https"
	}
	if addr == "" {
		return ""
	}

	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return ""
	}

	ip := net.ParseIP(host)
	switch {
	case host == "":
		host = ipv4Localhost
	case ip.IsUnspecified() && ip.To4() != nil:
		host = ipv4Localhost
	case ip.IsUnspecified():
		host = ipv6Localhost
	}

	return (&url.URL{
		Scheme: scheme,
		Host:   net.JoinHostPort(host, port),
		Path:   "/api/v1",
	}).String()
}
