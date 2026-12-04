// The string a Response was made from is kept on the Response, under this symbol: the server writes it at once, with
// its length, and does not go through the stream of the Response. A clone, or a Response made from the stream of
// another one, does not have it, and is written from its stream.
const kBody = Symbol('plt.lavoratore.response.body')

export function rememberBody (response, body) {
  response[kBody] = body
}

// Takes the body of a Response which was made from a string, as the server which sends it: the string, or undefined
// when the Response was made from something else, or when its body is not there to take, i.e. it was read, or the
// Worker holds a reader on it. Taking it uses the body, as reading its stream does: the Response cannot be read or
// sent again.
export function takeBufferedBody (response) {
  const body = response[kBody]

  if (body === undefined || response.bodyUsed || response.body === null || response.body.locked) {
    return undefined
  }

  // The string is not kept longer than the body it stands for
  response[kBody] = undefined

  // The stream is marked as disturbed at once, which is what bodyUsed tells; nothing is waited for
  response.body.cancel().catch(noop)
  return body
}

function noop () {}
