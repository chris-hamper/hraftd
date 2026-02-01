import http from 'k6/http'
import { sleep } from 'k6'

export const options = {
}

export function init() {

}

// The default exported function is gonna be picked up by k6 as the entry point for the test script. It will be executed repeatedly in "iterations" for the whole duration of the test.
export default function () {
  let key = Math.floor(Math.random() * 10000)
  let val = Math.floor(Math.random() * 1000000)

  http.post('http://192.168.42.182:11000/key', `{"${key}":"${val}"}`)
  http.get(`http://192.168.42.182:11000/key/${key}`)
}
