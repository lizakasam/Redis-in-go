package main

import (
	"encoding/binary"
	"fmt"
	"os"
)

func readRDBLength(data []byte, pos *int) (uint64, error) {
    if *pos >= len(data) {
        return 0, fmt.Errorf("unexpected end of RDB file")
    }

    first := data[*pos]
    *pos++
    encoding := first >> 6

    if encoding == 0 {
        return uint64(first & 0x3F), nil
    }

    if encoding == 1 {
        if *pos >= len(data) {
            return 0, fmt.Errorf("unexpected end of RDB file")
        }

        length := (uint64(first&0x3F) << 8) | uint64(data[*pos])
        *pos++
        return length, nil
    }

    if encoding == 2 {
        if first == 0x80 {
            if *pos+4 > len(data) {
                return 0, fmt.Errorf("unexpected end of RDB file")
            }
            length := binary.BigEndian.Uint32(data[*pos : *pos+4])
            *pos += 4
            return uint64(length), nil
        }

        if first == 0x81 {
            if *pos+8 > len(data) {
                return 0, fmt.Errorf("unexpected end of RDB file")
            }
            length := binary.BigEndian.Uint64(data[*pos : *pos+8])
            *pos += 8
            return length, nil
        }
    }

    return 0, fmt.Errorf("unsupported RDB length encoding")
}

func readRDBString(data []byte, pos *int) (string, error) {
    if *pos >= len(data) {
        return "", fmt.Errorf("unexpected end of RDB file")
    }
    first := data[*pos]
    if first>>6 == 3 {
        *pos++

        switch first & 0x3F {
        case 0:
            if *pos+1 > len(data) {
                return "", fmt.Errorf("unexpected end of RDB file")
            }

            value := int8(data[*pos])
            *pos++
            return fmt.Sprintf("%d", value), nil

        case 1:
            if *pos+2 > len(data) {
                return "", fmt.Errorf("unexpected end of RDB file")
            }

            value := int16(binary.LittleEndian.Uint16(data[*pos : *pos+2]))
            *pos += 2
            return fmt.Sprintf("%d", value), nil

        case 2:
            if *pos+4 > len(data) {
                return "", fmt.Errorf("unexpected end of RDB file")
            }

            value := int32(binary.LittleEndian.Uint32(data[*pos : *pos+4]))
            *pos += 4
            return fmt.Sprintf("%d", value), nil

        default:
            return "", fmt.Errorf("unsupported encoded string")
        }
    }

    length, err := readRDBLength(data, pos)
    if err != nil {
        return "", err
    }

    end := *pos + int(length)

    if end > len(data) {
        return "", fmt.Errorf("unexpected end of RDB file")
    }

    value := string(data[*pos:end])
    *pos = end

    return value, nil
}

func loadRDB(path string) error {
    data, err := os.ReadFile(path)
    if err != nil {
        return err
    }

    if len(data) < 9 || string(data[:5]) != "REDIS" {
        return fmt.Errorf("invalid RDB file")
    }

    pos := 9
	var expiry int64
	var hasExpiry bool

    for pos < len(data) {
        opcode := data[pos]
        pos++

        switch opcode {
        case 0xFF:
            return nil

        case 0xFA:
            _, err := readRDBString(data, &pos)
            if err != nil {
                return err
            }

            _, err = readRDBString(data, &pos)
            if err != nil {
                return err
            }

        case 0xFE:
            _, err := readRDBLength(data, &pos)
            if err != nil {
                return err
            }

        case 0xFB:
            _, err := readRDBLength(data, &pos)
            if err != nil {
                return err
            }

            _, err = readRDBLength(data, &pos)
            if err != nil {
                return err
            }

        case 0xFC:
    		if pos+8 > len(data) {
        		return fmt.Errorf("unexpected end of RDB file")
    		}

    		expiry = int64(binary.LittleEndian.Uint64(data[pos : pos+8]))
    		pos += 8
    		hasExpiry = true

        case 0xFD:
    		if pos+4 > len(data) {
        		return fmt.Errorf("unexpected end of RDB file")
    		}

    		expiry = int64(binary.LittleEndian.Uint32(data[pos:pos+4])) * 1000
    		pos += 4
    		hasExpiry = true

        case 0xF8:
            _, err := readRDBLength(data, &pos)
            if err != nil {
                return err
            }

        case 0xF9:
            pos++

        default:
            if opcode != 0 {
                return fmt.Errorf("unsupported RDB value type: %d", opcode)
            }

            key, err := readRDBString(data, &pos)
            if err != nil {
                return err
            }

            value, err := readRDBString(data, &pos)
            if err != nil {
                return err
            }

            db[key] = value
			if hasExpiry {
    			keyExpiry[key] = expiry
    			hasExpiry = false
    			expiry = 0
			}
        }

        if pos > len(data) {
            return fmt.Errorf("unexpected end of RDB file")
        }
    }

    return nil
}
