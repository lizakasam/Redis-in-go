package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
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
func validateID(key string, id string) (string,error) {
	if id =="*"{
		ms:=uint64(time.Now().UnixMilli())
		seq:=uint64(0)

		if len(streams[key]) > 0{
			lastID:= streams[key][len(streams[key])-1].ID
			lastParts:= strings.Split(lastID, "-")
			
			lastMs, _:=strconv.ParseUint(lastParts[0],10,64)
			lastSeq, _:= strconv.ParseUint(lastParts[1],10,64)

			if ms<=lastMs{
				ms=lastMs
				seq=lastSeq+1
			}
		}
		id = fmt.Sprintf("%d-%d",ms,seq)
		fmt.Println("Generated ID:", id)
	}
    parts := strings.Split(id, "-")
	
    if len(parts) != 2 {
        return "", fmt.Errorf("invalid stream ID")
    }
    ms, err := strconv.ParseUint(parts[0], 10, 64)
    if err != nil {
        return "",err
    }
	seq := uint64(0)

    if parts[1] == "*" {
        if len(streams[key]) > 0 {
            lastID := streams[key][len(streams[key])-1].ID
            lastParts := strings.Split(lastID, "-")

            lastMs, _ := strconv.ParseUint(lastParts[0], 10, 64)
            lastSeq, _ := strconv.ParseUint(lastParts[1], 10, 64)

            if ms <= lastMs {
    			ms = lastMs
    			seq = lastSeq + 1
			}
        }
		if ms == 0 && seq == 0 {
            seq = 1
        }

        id = fmt.Sprintf("%d-%d", ms, seq)
    } else {
        seq, err = strconv.ParseUint(parts[1], 10, 64)
        if err != nil {
            return  "",err
        }
    }
    if ms == 0 && seq == 0 {
        return "",fmt.Errorf("The ID specified in XADD must be greater than 0-0")
    }
    if len(streams[key]) > 0 {
        lastID := streams[key][len(streams[key])-1].ID
        lastParts := strings.Split(lastID, "-")

        lastMs, _ := strconv.ParseUint(lastParts[0], 10, 64)
        lastSeq, _ := strconv.ParseUint(lastParts[1], 10, 64)

        if ms < lastMs || (ms == lastMs && seq <= lastSeq) {
            return "",fmt.Errorf("The ID specified in XADD is equal or smaller than the target stream top item")
        }
    }
    return id, nil
}
var db= make(map[string]string)
var list= make(map[string][]string)
var listMutex sync.Mutex
var streams = make(map[string][]StreamEntry)

type  StreamEntry struct{
	ID    string
	Fields map[string]string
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
				case "BLPOP":
    			key := parsestring[4]
    			timeout, _ := strconv.ParseFloat(parsestring[6],64)

    			start := time.Now()
    			for {
        			listMutex.Lock()
        			if len(list[key]) > 0 {
            		val := list[key][0]
            		list[key] = list[key][1:]
            		listMutex.Unlock()
            		res := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",len(key), key,len(val), val,)

            		conn.Write([]byte(res))
            		break
        		}
        		listMutex.Unlock()

        		if timeout > 0 && time.Since(start) >= time.Duration(timeout* float64(time.Second)) {
            		conn.Write([]byte("*-1\r\n"))
            		break
        		}
        		time.Sleep(10 * time.Millisecond)
    			}
			case "TYPE":
    			key := parsestring[4]

    			if _, ok := db[key]; ok {
        			conn.Write([]byte("+string\r\n"))
				} else if _,ok:= streams[key]; ok{
					conn.Write([]byte("+stream\r\n"))
    			} else if _, ok := list[key]; ok {
        			conn.Write([]byte("+list\r\n"))
    			} else {
        			conn.Write([]byte("+none\r\n"))
    			}
			case "XADD":
				key:= parsestring[4]
				id:= parsestring[6]
				fields:= make(map[string]string)

				id, err:=validateID(key,id)
				if err!=nil{
					conn.Write([]byte("-ERR " + err.Error() + "\r\n"))
        			break
				}
				for i:=8;i<len(parsestring);i+=4{
					field:= parsestring[i]
					value:= parsestring[i+2]
					fields[field]=value
				}

				streams[key]=append(streams[key], StreamEntry{
					ID:  id,
					Fields: fields,
				})
				res:=fmt.Sprintf("$%d\r\n%s\r\n",len(id),id)
				conn.Write([]byte(res))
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