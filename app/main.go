package main

import (
	"crypto/sha256"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

var db= make(map[string]string)
var list= make(map[string][]string)
var listMutex sync.Mutex
var streams = make(map[string][]StreamEntry)
var streamsMutex sync.RWMutex
var dbMutex sync.Mutex
var keyExpiry = make(map[string]int64)
var defaultNoPass = true
var defaultPasswords []string
var keyVersions = make(map[string]int)

type StreamEntry struct {
    ID     string
    Fields map[string]string
}

type ValueExpiration struct {
    Value string
}

var kvs = make(map[string]*ValueExpiration)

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

func parseRangeID(id string, isStart bool) (uint64, uint64, error) {
	if id == "-" {
    	return 0, 0, nil
	}
	if id == "+" {
    	return ^uint64(0), ^uint64(0), nil
	}
    parts := strings.Split(id, "-")

    ms, err := strconv.ParseUint(parts[0], 10, 64)
    if err != nil {
        return 0, 0, err
    }

    seq := uint64(0)

    if len(parts) == 2 {
        seq, err = strconv.ParseUint(parts[1], 10, 64)
        if err != nil {
            return 0, 0, err
        }
    } else if !isStart {
        seq = ^uint64(0)
    }

    return ms, seq, nil
}

func handleConnection(conn net.Conn){
	var transaction bool
	var transactioncmds [][]string
	isAuthenticated := defaultNoPass
	watchedKeys := make(map[string]int)

	buf:=make([]byte,1024)
		defer conn.Close()
		for{
			n,err:= conn.Read(buf)
			if err!=nil{
				break
			}
			msg:= string(buf[:n])
			fmt.Printf("received: %q\n", msg)

			parsestring := handleParser(msg)
			if len(parsestring) < 3 {
            continue
        	}

			data:= strings.ToUpper(parsestring[2])

			if transaction && data == "WATCH" {
    			conn.Write([]byte("-ERR WATCH inside MULTI is not allowed\r\n"))
    			continue
			}

			if !isAuthenticated && data != "AUTH" {
    			conn.Write([]byte("-NOAUTH Authentication required.\r\n"))
    			continue
			}
			if transaction{
				switch data{
				case"EXEC":
				//
				case"DISCARD":
					transaction=false
					transactioncmds=[][]string{}
					watchedKeys = make(map[string]int)
					conn.Write([]byte("+OK\r\n"))
					continue
				case "MULTI":
        			conn.Write([]byte("-ERR MULTI calls can not be nested\r\n"))
        			continue
    			default:
        			transactioncmds = append(transactioncmds, parsestring)
        			conn.Write([]byte("+QUEUED\r\n"))
        			continue
				}
			}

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
					dbMutex.Lock()
					db[parsestring[4]]=parsestring[6]
					keyVersions[parsestring[4]]++
					dbMutex.Unlock()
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
					key:= parsestring[4]
					dbMutex.Lock()
					_, exists := db[parsestring[4]]

					if exists {
            			expiry, hasExpiry := keyExpiry[key]

            			if hasExpiry && time.Now().UnixMilli() >= expiry {
                			delete(db, key)
                			delete(keyExpiry, key)
                			exists = false
            			}
        			}
					dbMutex.Unlock()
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
			case "LLEN":
				key:= parsestring[4]
				s:=len(list[key])
				res:= fmt.Sprintf(":%d\r\n",s)
				conn.Write([]byte(res))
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
				}else if _, ok:=streams[key]; ok{
					conn.Write([]byte("+stream\r\n"))
    			} else if _, ok := list[key]; ok {
        			conn.Write([]byte("+list\r\n"))
    			} else {
        			conn.Write([]byte("+none\r\n"))
    			}
			case"XADD":
				key:= parsestring[4]
				id:= parsestring[6]
				fields := make(map[string]string)

				id, err:= validateID(key,id)

				if err!=nil{
					conn.Write([]byte("-ERR "+ err.Error()+"\r\n"))
					break
				}
    			for i := 8; i < len(parsestring)-1; i += 4 {
        			field := parsestring[i]
        			value := parsestring[i+2]
        			fields[field] = value
    			}
				streamsMutex.Lock()

    			streams[key] = append(streams[key], StreamEntry{
        			ID:     id,
        			Fields: fields,
    			})

				streamsMutex.Unlock()

    			res := fmt.Sprintf("$%d\r\n%s\r\n", len(id), id)
    			conn.Write([]byte(res))
			case "XRANGE":
    			key := parsestring[4]
    			startID := parsestring[6]
    			endID := parsestring[8]

    			startMs, startSeq, err := parseRangeID(startID, true)
    			if err != nil {
        			conn.Write([]byte("-ERR invalid start ID\r\n"))
        			break
   			 	}

    			endMs, endSeq, err := parseRangeID(endID, false)
    			if err != nil {
        			conn.Write([]byte("-ERR invalid end ID\r\n"))
        			break
    			}
		    	entries := streams[key]
    			result := []StreamEntry{}

    			for i := 0; i < len(entries); i++ {
        			parts := strings.Split(entries[i].ID, "-")

        			ms, _ := strconv.ParseUint(parts[0], 10, 64)
        			seq, _ := strconv.ParseUint(parts[1], 10, 64)

        			if (ms > startMs || (ms == startMs && seq >= startSeq)) &&
           			(ms < endMs || (ms == endMs && seq <= endSeq)) {
            			result = append(result, entries[i])
       				}
    			}
			    res := fmt.Sprintf("*%d\r\n", len(result))
    			for i := 0; i < len(result); i++ {
        			entry := result[i]
        			res += "*2\r\n"
        			res += fmt.Sprintf("$%d\r\n%s\r\n", len(entry.ID), entry.ID)
        			res += fmt.Sprintf("*%d\r\n", len(entry.Fields)*2)
        			for field, value := range entry.Fields {
            			res += fmt.Sprintf("$%d\r\n%s\r\n", len(field), field)
            			res += fmt.Sprintf("$%d\r\n%s\r\n", len(value), value)
        			}
    			}
    			conn.Write([]byte(res))
			case "XREAD":
				blockMs := int64(-1)
    			startIndex := 6
    			if strings.ToUpper(parsestring[4]) == "BLOCK" {
        			blockMs, err = strconv.ParseInt(parsestring[6], 10, 64)
        			if err != nil || blockMs < 0 {
            			conn.Write([]byte("-ERR timeout is invalid\r\n"))
            			break
        			}
        			startIndex = 10
    			}

				count := (len(parsestring) - startIndex) / 4
    			keys := make([]string, count)
    			ids := make([]string, count)

    			for i := 0; i < count; i++ {
        		keys[i] = parsestring[startIndex+i*2]
        		ids[i] = parsestring[startIndex+count*2+i*2]
    			}
				startMs := make([]uint64, count)
				startSeq := make([]uint64, count)

				for i := 0; i < count; i++ {

					if ids[i] == "$" {
        				streamsMutex.RLock()
        				entries := streams[keys[i]]
        				if len(entries) > 0 {
            			ids[i] = entries[len(entries)-1].ID
        			} else {
            				ids[i] = "0-0"
        				}
        				streamsMutex.RUnlock()
    				}
    				ms, seq, err := parseRangeID(ids[i], true)

    				if err != nil || ids[i] == "-" || ids[i] == "+" {
        				conn.Write([]byte("-ERR Invalid stream ID specified as stream command argument\r\n"))
        				return
    				}
    				startMs[i] = ms
    				startSeq[i] = seq
				}
				startTime := time.Now()
				var allResults [][]StreamEntry
				countResults := 0
				for {
    				allResults = make([][]StreamEntry, count)

    				for i := 0; i < count; i++ {
        				streamsMutex.RLock()
        				entries := streams[keys[i]]	
        				for j := 0; j < len(entries); j++ {
            				parts := strings.Split(entries[j].ID, "-")
            				ms, _ := strconv.ParseUint(parts[0], 10, 64)
            				seq, _ := strconv.ParseUint(parts[1], 10, 64)

            				if ms > startMs[i] || (ms == startMs[i] && seq > startSeq[i]) {
                				allResults[i] = append(allResults[i], entries[j])
            				}
        				}
        				streamsMutex.RUnlock()
        				if len(allResults[i]) > 0 {
            				countResults++
        				}
    				}
    				// Entries found
    				if countResults > 0 {
        			break
    				}
    				// BLOCK not specified
    				if blockMs == -1 {
        			conn.Write([]byte("*0\r\n"))
        			return
    				}
    				// Timeout reached
    				if blockMs > 0 && time.Since(startTime).Milliseconds() >= blockMs {
        			conn.Write([]byte("*-1\r\n"))
        			return
    				}
    				time.Sleep(10 * time.Millisecond)
				}
				res := fmt.Sprintf("*%d\r\n", countResults)

				for i := 0; i < count; i++ {
    				if len(allResults[i]) == 0 {
        				continue
    				}
    			res += "*2\r\n"
    			res += fmt.Sprintf("$%d\r\n%s\r\n", len(keys[i]), keys[i])
    			res += fmt.Sprintf("*%d\r\n", len(allResults[i]))
    			for j := 0; j < len(allResults[i]); j++ {
        			entry := allResults[i][j]
        			res += "*2\r\n"
    				res += fmt.Sprintf("$%d\r\n%s\r\n", len(entry.ID), entry.ID)
        			res += fmt.Sprintf("*%d\r\n", len(entry.Fields)*2)
        		for field, value := range entry.Fields {
            		res += fmt.Sprintf("$%d\r\n%s\r\n", len(field), field)
            		res += fmt.Sprintf("$%d\r\n%s\r\n", len(value), value)
        		}
    			}
				}
				conn.Write([]byte(res))
			case"INCR":
				val,exists:= db[parsestring[4]]
				num:=0

				if exists{
					num,err=strconv.Atoi(val)

					if err!=nil{
						conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
            			break
					}
				}
				num++
				val=strconv.Itoa(num)
				db[parsestring[4]]=val
				keyVersions[parsestring[4]]++
				res:=fmt.Sprintf(":%d\r\n",num)
				conn.Write([]byte(res))
			case "MULTI":
				transaction=true
				transactioncmds=[][]string{}
				conn.Write([]byte("+OK\r\n"))
			case"EXEC":
				if !transaction {
        			conn.Write([]byte("-ERR EXEC without MULTI\r\n"))
       				break
    			}
				changed := false
    			dbMutex.Lock()

    			for key, oldVersion := range watchedKeys {
        			if keyVersions[key] != oldVersion {
            		changed = true
            		break
        			}
    			}

    			dbMutex.Unlock()

			    if changed {
        			transaction = false
        			transactioncmds = [][]string{}
        			watchedKeys = make(map[string]int)

        			conn.Write([]byte("*-1\r\n"))
        			break
    			}

				transaction=false
				res := fmt.Sprintf("*%d\r\n", len(transactioncmds))
				for i:=0;i<len(transactioncmds);i++{
					command:=transactioncmds[i]
					cmd:= strings.ToUpper(command[2])

					switch cmd{
						case"SET":
							db[command[4]]=command[6]
							keyVersions[command[4]]++
							res+="+OK\r\n"
						case"INCR":
							val,exists:= db[command[4]]
							num:=0

							if exists{
								num,err=strconv.Atoi(val)

							if err!=nil{
								res+="-ERR value is not an integer or out of range\r\n"
            					continue
							}
							}
							num++
							val=strconv.Itoa(num)
							db[command[4]]=val
							keyVersions[command[4]]++
							res+=fmt.Sprintf(":%d\r\n",num)
						case"GET":
							val,exists:=db[command[4]]
							if exists {
        						res += fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)
    						} else {
        						res += "$-1\r\n"
   							}
					}
				}
				transactioncmds=[][]string{}
				watchedKeys = make(map[string]int)
				conn.Write([]byte(res))
			case "DISCARD":
    			if !transaction {
        			conn.Write([]byte("-ERR DISCARD without MULTI\r\n"))
        			break
    			}
    			transaction = false
    			transactioncmds = [][]string{}
				watchedKeys = make(map[string]int)
    			conn.Write([]byte("+OK\r\n"))
			case "CONFIG": 
				subcmd:= strings.ToUpper(parsestring[4])
				if subcmd=="GET"{
					val,exists:=kvs[parsestring[6]]
					if !exists {
            			conn.Write([]byte("*0\r\n"))
            			break
        			}
					res:= fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",len(parsestring[6]),parsestring[6],len(val.Value),val.Value)
					conn.Write([]byte(res))
				}
			case "KEYS":
    			pattern := parsestring[4]

    			if pattern == "*" {
        			keys := []string{}

        			for key := range db {
            			keys = append(keys, key)
        			}
        			res := fmt.Sprintf("*%d\r\n", len(keys))
        			for i := 0; i < len(keys); i++ {
            			res += fmt.Sprintf("$%d\r\n%s\r\n", len(keys[i]), keys[i])
        			}
        			conn.Write([]byte(res))
    			}
			case "ACL":
    			if strings.ToUpper(parsestring[4]) == "WHOAMI" {
        			response := "$7\r\ndefault\r\n"
       				conn.Write([]byte(response))
				}else if strings.ToUpper(parsestring[4]) == "GETUSER" {
    				username := parsestring[6]

    				if username == "default" {
        				response := "*4\r\n"
        				response += "$5\r\nflags\r\n"

        			if defaultNoPass {
            			response += "*1\r\n$6\r\nnopass\r\n"
        			} else {
            			response += "*0\r\n"
        			}

        			response += "$9\r\npasswords\r\n"
        			response += fmt.Sprintf("*%d\r\n", len(defaultPasswords))

        			for i := 0; i < len(defaultPasswords); i++ {
            			response += fmt.Sprintf("$%d\r\n%s\r\n",
                		len(defaultPasswords[i]), defaultPasswords[i])
        			}
        			conn.Write([]byte(response))
    				}
    			} else if strings.ToUpper(parsestring[4])== "SETUSER"{
					username := parsestring[6]
    				rule := parsestring[8]

    				if username == "default" && strings.HasPrefix(rule, ">") {
        				password := rule[1:]
        				hash := sha256.Sum256([]byte(password))
        				hashedPassword := fmt.Sprintf("%x", hash[:])
        				defaultPasswords = append(defaultPasswords, hashedPassword)
        				defaultNoPass = false

        				conn.Write([]byte("+OK\r\n"))
					}
				}
			case "AUTH":
    			username := parsestring[4]
    			password := parsestring[6]

    			if username != "default" {
        			conn.Write([]byte("-WRONGPASS invalid username-password pair or user is disabled.\r\n"))
        			break
    			}

    			hash := sha256.Sum256([]byte(password))
    			hashedPassword := fmt.Sprintf("%x", hash[:])

    			found := false

    			for i := 0; i < len(defaultPasswords); i++ {
        			if defaultPasswords[i] == hashedPassword {
            			found = true
            			break
        			}
    			}

    			if found {
					isAuthenticated=true 
        			conn.Write([]byte("+OK\r\n"))
    			} else {
        			conn.Write([]byte("-WRONGPASS invalid username-password pair or user is disabled.\r\n"))
    			}
			case "WATCH":
				if transaction {
        			conn.Write([]byte("-ERR WATCH inside MULTI is not allowed\r\n"))
    			} else {
					dbMutex.Lock()
        			for i := 4; i < len(parsestring); i += 2 {
            			key := parsestring[i]
            			watchedKeys[key] = keyVersions[key]
        			}
        			dbMutex.Unlock()

    				conn.Write([]byte("+OK\r\n"))
				}
			case "UNWATCH":
    			watchedKeys = make(map[string]int)
    			conn.Write([]byte("+OK\r\n")) 
			}
		}
}
func main() {
	fmt.Println("Logs from your program will appear here!")
	dir:=flag.String("dir","","Path to RDB file directory.")
	dbFile:= flag.String("dbfilename","","Name of the RDB file.")
	flag.Parse()
	kvs["dir"]= &ValueExpiration{Value: *dir}
	kvs["dbfilename"]=&ValueExpiration{Value: *dbFile}

	rdbPath := filepath.Join(*dir, *dbFile)

    err := loadRDB(rdbPath)
    if err != nil {
		if !os.IsNotExist(err){
        fmt.Println("Error loading RDB:", err)
        return
		}
    }

	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("Failed to bind to port 6379")
	 	os.Exit(1)
	}
	defer l. Close()
	for{
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection: ", err.Error())
	 		continue
		}
		go handleConnection(conn)
	}
}
