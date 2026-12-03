package jing.grpc.codec

object Hex {
  def encode(bytes: Array[Byte]): String = {
    val out = new StringBuilder(bytes.length * 2)
    var i = 0
    while i < bytes.length do {
      val value = bytes(i) & 0xff
      out.append(Character.forDigit(value >>> 4, 16))
      out.append(Character.forDigit(value & 0x0f, 16))
      i += 1
    }
    out.result()
  }

  def decode(hex: String): Array[Byte] = {
    require(hex.length % 2 == 0, "descriptor hex has an odd length")
    val out = new Array[Byte](hex.length / 2)
    var i = 0
    while i < out.length do {
      val hi = Character.digit(hex.charAt(i * 2), 16)
      val lo = Character.digit(hex.charAt(i * 2 + 1), 16)
      if hi < 0 || lo < 0 then throw new IllegalArgumentException("descriptor hex is not hexadecimal")
      out(i) = ((hi << 4) | lo).toByte
      i += 1
    }
    out
  }
}
