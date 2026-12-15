package main

import (
	"fmt"
	"net"
	"os"
)

func handleConnection(conn net.Conn){
	buf:=make([]byte,1024)
	defer conn.Close()
	for{
		n,err:= conn.Read(buf)
		if err!=nil{
			fmt.Println("redis-cli error:",err.Error())
			break
		}
		fmt.Println("recieved: ", string(buf[:n]))
		conn.Write([]byte("+PONG\r\n"))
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