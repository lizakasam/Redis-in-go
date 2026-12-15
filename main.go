package main

import (
	"fmt"
	"net"
	"os"
)

func main(){
	fmt.Println("Logs")
	l,err:= net.Listen("tcp","0.0.0.0:6379")

	if err!=nil{
		fmt.Println("Failed to bind to port")
		os.Exit(1)
	}

	_, err = l.Accept()
	if err!= nil{
		fmt.Println("Error in accepting connection", err.Error())
		os.Exit(1)
	}
}