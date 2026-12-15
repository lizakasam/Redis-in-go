package main

import (
	"fmt"
	"net"
	"os"
	"strings"
)

func handleParser(request string)[]string {
	data:= strings.Split(request, "\r\n")
	return data
}

func handleConnection(conn net.Conn){
	buf:=make([]byte,1024)
	defer conn.Close()
	for{
		n,err:= conn.Read(buf)
		if err!=nil{
			fmt.Println("redis-cli error:",err.Error())
			break
		}
		msg:= string(buf[:n])
			fmt.Printf("received: %q\n", msg)

			parsestring := handleParser(msg)
			if len(parsestring) < 3 {
            continue
        	}

			data:= strings.ToUpper(parsestring[2])

			switch data {
			case "ECHO":
    			if len(parsestring) > 4 && parsestring[4] != "" {
        			response := fmt.Sprintf("$%d\r\n%s\r\n", len(parsestring[4]), parsestring[4])
        			conn.Write([]byte(response))
				}
			case "PING":
				conn.Write([]byte("+PONG\r\n"))
			}
			
		}
}

func main(){
	fmt.Println("Logs")
	l,err:= net.Listen("tcp","0.0.0.0:6379")

	if err!=nil{
		fmt.Println("Failed to bind to port")
		os.Exit(1)
	}
	defer l.Close()

	for{
		conn, err := l.Accept()
		if err!= nil{
			fmt.Println("Error in accepting connection", err.Error())
			continue
		}
		go handleConnection(conn)
	}
}