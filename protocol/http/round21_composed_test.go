package http

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks"
)

// startRound21SOCKS5Relay is a minimal no-auth SOCKS5 CONNECT relay: it parses a
// greeting and CONNECT request, dials the target, replies success and relays both
// directions. It is deliberately separate from the whitebox fake in the socks
// package so the composition crosses the real protocol boundary.
func startRound21SOCKS5Relay(t *testing.T) M.Socksaddr {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func() {
				defer conn.Close()
				reader := bufio.NewReader(conn)
				header := make([]byte, 2)
				if _, err := io.ReadFull(reader, header); err != nil {
					return
				}
				methods := make([]byte, int(header[1]))
				if _, err := io.ReadFull(reader, methods); err != nil {
					return
				}
				if _, err := conn.Write([]byte{5, 0}); err != nil {
					return
				}
				request := make([]byte, 4)
				if _, err := io.ReadFull(reader, request); err != nil {
					return
				}
				var host string
				switch request[3] {
				case 1:
					address := make([]byte, 4)
					if _, err := io.ReadFull(reader, address); err != nil {
						return
					}
					host = net.IP(address).String()
				case 4:
					address := make([]byte, 16)
					if _, err := io.ReadFull(reader, address); err != nil {
						return
					}
					host = net.IP(address).String()
				case 3:
					length := make([]byte, 1)
					if _, err := io.ReadFull(reader, length); err != nil {
						return
					}
					domain := make([]byte, int(length[0]))
					if _, err := io.ReadFull(reader, domain); err != nil {
						return
					}
					host = string(domain)
				default:
					return
				}
				portBytes := make([]byte, 2)
				if _, err := io.ReadFull(reader, portBytes); err != nil {
					return
				}
				port := binary.BigEndian.Uint16(portBytes)
				target, err := net.Dial("tcp", net.JoinHostPort(host, strconv.Itoa(int(port))))
				if err != nil {
					_, _ = conn.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
					return
				}
				defer target.Close()
				if _, err := conn.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0}); err != nil {
					return
				}
				go func() { _, _ = io.Copy(target, reader) }()
				_, _ = io.Copy(conn, target)
			}()
		}
	}()
	return M.ParseSocksaddrHostPort("127.0.0.1", uint16(listener.Addr().(*net.TCPAddr).Port)).Unwrap()
}

// startRound21HTTPConnectEchoProxy is a minimal HTTP CONNECT proxy that accepts the
// tunnel and echoes bytes, proving the HTTP client is actually talking through the
// SOCKS relay rather than to the echo target directly.
func startRound21HTTPConnectEchoProxy(t *testing.T) M.Socksaddr {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func() {
				defer conn.Close()
				reader := bufio.NewReader(conn)
				if _, err := httpRequestLine(reader); err != nil {
					return
				}
				if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
					return
				}
				_, _ = io.Copy(conn, reader)
			}()
		}
	}()
	return M.ParseSocksaddrHostPort("127.0.0.1", uint16(listener.Addr().(*net.TCPAddr).Port)).Unwrap()
}

// httpRequestLine consumes an HTTP CONNECT request head (request line plus all
// header lines up to the blank line) and returns its first line.
func httpRequestLine(reader *bufio.Reader) (string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	first := line
	for {
		line, err = reader.ReadString('\n')
		if err != nil {
			return first, err
		}
		if line == "\r\n" {
			return first, nil
		}
	}
}

func TestHTTPClientOverSOCKS5ClientComposed(t *testing.T) {
	socksAddr := startRound21SOCKS5Relay(t)
	httpProxyAddr := startRound21HTTPConnectEchoProxy(t)

	socksClient := socks.NewClient(round21Dialer{}, socksAddr, socks.Version5, "", "")
	httpClient := NewClient(Options{Dialer: socksClient, Server: httpProxyAddr})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := httpClient.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort("example.test", 80))
	if err != nil {
		t.Fatalf("HTTP client over SOCKS5 client: %v", err)
	}
	defer conn.Close()
	if _, err = conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, 4)
	if _, err = io.ReadFull(conn, reply); err != nil {
		t.Fatalf("read composed tunnel echo: %v", err)
	}
	if string(reply) != "ping" {
		t.Fatalf("composed tunnel echo = %q, want ping", reply)
	}
}
