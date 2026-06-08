import 'dart:convert';
import 'dart:typed_data';
import 'package:buffer/buffer.dart';
import 'package:mysql_client_plus/exception.dart';
import 'package:tuple/tuple.dart';

extension MySQLUint8ListExtension on Uint8List {
  Tuple2<String, int> getUtf8NullTerminatedString(int startOffset) {
    final tmp = Uint8List.sublistView(this, startOffset)
        .takeWhile((value) => value != 0);

    return Tuple2(utf8.decode(tmp.toList()), tmp.length + 1);
  }

  String getUtf8StringEOF(int startOffset) {
    final tmp = Uint8List.sublistView(this, startOffset);
    return utf8.decode(tmp);
  }

  Tuple2<String, int> getUtf8LengthEncodedString(int startOffset) {
    final tmp = Uint8List.sublistView(this, startOffset);
    final bd = ByteData.sublistView(tmp);

    final strLength = bd.getVariableEncInt(0);

    final tmp2 = Uint8List.sublistView(
      tmp,
      strLength.item2,
      strLength.item2 + strLength.item1.toInt(),
    );

    return Tuple2(utf8.decode(tmp2), strLength.item2 + strLength.item1.toInt());
  }

  Tuple2<Uint8List, int> getLengthEncodedBytes(int startOffset) {
    final tmp = Uint8List.sublistView(this, startOffset);
    final bd = ByteData.sublistView(tmp);

    final lengthTuple = bd.getVariableEncInt(0);
    final length = lengthTuple.item1.toInt();
    final totalLength = lengthTuple.item2 + length;

    final bytes = Uint8List.sublistView(tmp, lengthTuple.item2, totalLength);
    return Tuple2(bytes, totalLength);
  }
}

extension MySQLByteDataExtension on ByteData {
  /// Decodes a MySQL length-encoded integer (packet length) starting at [startOffset].
  ///
  /// Returns a tuple of (value, bytesConsumed).
  ///
  /// MySQL length encoding:
  /// - 0x00–0xfa (0–250): value = firstByte, size = 1
  /// - 0xfb         (251) : NULL marker, value = 0 (caller should check separately), size = 1
  /// - 0xfc         (252) : next 2 bytes little-endian, size = 3
  /// - 0xfd         (253) : next 3 bytes little-endian, size = 4
  /// - 0xfe         (254) : next 8 bytes little-endian, size = 9
  /// - 0xff         (255) : invalid
  Tuple2<BigInt, int> getVariableEncInt(int startOffset) {
    final firstByte = getUint8(startOffset);

    if (firstByte <= 0xfa) {
      return Tuple2(BigInt.from(firstByte), 1);
    }

    if (firstByte == 0xfb) {
      // NULL marker
      return Tuple2(BigInt.zero, 1);
    }

    if (firstByte == 0xfc) {
      final value = getUint16(startOffset + 1, Endian.little);
      return Tuple2(BigInt.from(value), 3);
    }

    if (firstByte == 0xfd) {
      final value = getUint24(startOffset + 1);
      return Tuple2(BigInt.from(value), 4);
    }

    if (firstByte == 0xfe) {
      final value = getUint64(startOffset + 1, Endian.little);
      return Tuple2(BigInt.from(value), 9);
    }

    // 0xff is invalid for length-encoded integers
    throw MySQLProtocolException(
        "Wrong first byte 0xff, while decoding getVariableEncInt");
  }

  int getUint24(int startOffset) {
    final bd = ByteData(4);
    bd.setUint8(0, getUint8(startOffset));
    bd.setUint8(1, getUint8(startOffset + 1));
    bd.setUint8(2, getUint8(startOffset + 2));
    bd.setUint8(3, 0);
    return bd.getUint32(0, Endian.little);
  }

  int getInt2(int startOffset) {
    final bd = ByteData(2);
    bd.setUint8(0, getUint8(startOffset));
    bd.setUint8(1, getUint8(startOffset + 1));

    return bd.getUint16(0, Endian.little);
  }

  int getInt3(int startOffset) {
    final bd = ByteData(4);
    bd.setUint8(0, getUint8(startOffset));
    bd.setUint8(1, getUint8(startOffset + 1));
    bd.setUint8(2, getUint8(startOffset + 2));
    bd.setUint8(3, 0);

    return bd.getUint32(0, Endian.little);
  }
}

extension MySQLByteWriterExtension on ByteDataWriter {
  void writeVariableEncInt(int value) {
    if (value < 251) {
      writeUint8(value);
    } else if (value >= 251 && value < 65536) {
      writeUint8(0xfc);
      writeInt16(value);
    } else if (value >= 65536 && value < 16777216) {
      writeUint8(0xfd);
      final bd = ByteData(4);
      bd.setInt32(0, value, Endian.little);
      write(bd.buffer.asUint8List().sublist(0, 3));
    } else if (value >= 16777216) {
      writeUint8(0xfe);
      writeInt64(value);
    }
  }
}
