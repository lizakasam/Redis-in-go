package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

func handleParser(request string)[]string {
	data:= strings.Split(request, "\r\n")
	return data
}
func handleExpiry(request string, expiry int)int{
	request=strings.ToUpper(request)
	switch request{
	case "EX":
		return int(time.Duration(expiry)*time.Second)
	case "PX":
		return int(time.Duration(expiry)*time.Millisecond)
	}
	return 0;
}

var db= make(map[string]string)
var list= make(map[string][]string)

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
			case "SET":
				if len(parsestring)>6{
					db[parsestring[4]]=parsestring[6]
				if len(parsestring)>10{
					go func() {
					expiry,err:= strconv.Atoi(parsestring[10])
					if err == nil && expiry > 0 {
                	expirytime:= handleExpiry(parsestring[8], expiry)
					time.Sleep(time.Duration(expirytime))
					delete(db,parsestring[4])
            		}
				    }()
				}
				_, err=conn.Write([]byte("+OK\r\n"))
				}
			case "GET":
				if len(parsestring)> 4 {
					_, exists := db[parsestring[4]]
					if exists{
        			response := fmt.Sprintf("$%d\r\n%s\r\n", len(db[parsestring[4]]), db[parsestring[4]])
        			conn.Write([]byte(response))
					}else{
						conn.Write([]byte("$-1\r\n"))
					}
				}
			case "RPUSH":
				if len(parsestring)>6{
					key:=parsestring[4]
					for i:=6; i<len(parsestring)-1;i+=2{
						list[key]=append(list[key],parsestring[i])
					}
					s:=len(list[key])
					res:= fmt.Sprintf(":%d\r\n",s)
					conn.Write([]byte(res))
				}
			case "LRANGE":
				if len(parsestring) > 8{
					key:=parsestring[4]
					start,_:= strconv.Atoi(parsestring[6])
					stop,_ := strconv.Atoi(parsestring[8])

					arr:=list[key]
					
					if start<0{
						start= len(arr)+start
					}
					if stop<0{
						stop=len(arr)+stop
					}
					if start <0{
						start=0
					}
					if start>= len(arr) || start>stop  {
						conn.Write([]byte("*0\r\n"))
						break
					}

					if stop>=len(arr){
						stop=len(arr)-1
					}
					res:=fmt.Sprintf("*%d\r\n",stop-start+1)
					
					for i:=start; i<=stop;i++{
						res+=fmt.Sprintf("$%d\r\n%s\r\n",len(arr[i]),arr[i])
					}
					conn.Write([]byte(res))
				}
			case "LPUSH":
				if len(parsestring)>6{
					key:=parsestring[4]
					for i:=6; i<len(parsestring);i+=2{
						list[key]=append([]string{parsestring[i]},list[key]...)
					}
					s:=len(list[key])
					res:= fmt.Sprintf(":%d\r\n",s)
					conn.Write([]byte(res))
				}
			case "LPOP":
				key:= parsestring[4]
				if len(parsestring)<=6{
					if len(list[key])==0{
						conn.Write([]byte("$-1\r\n"))
					}else {
						del:= list[key][0]
						list[key]=list[key][1:]

						res:=fmt.Sprintf("$%d\r\n%s\r\n",len(del),del)
						conn.Write([]byte(res))
					}
				}else{
					numofel,_:=strconv.Atoi(parsestring[6])
					numofel=min(numofel, len(list[key]))
					if len(list[key])==0{
						conn.Write([]byte("*0\r\n"))
					}else {
						res:=fmt.Sprintf("*%d\r\n",numofel)
						for i:=0;i<numofel;i++{
							arr:= list[key][0]
							list[key]=list[key][1:]
							res+=fmt.Sprintf("$%d\r\n%s\r\n",len(arr),arr)
						}
						conn.Write([]byte(res))
					}
				}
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