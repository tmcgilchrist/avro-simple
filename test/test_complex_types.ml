(** Tests for complex types (arrays, maps, unions) *)

let test_array () =
  let open Avro_simple in
  let value = [| 1; 2; 3; 4; 5 |] in
  let codec = Codec.array Codec.int in
  let encoded = Codec.encode_to_bytes codec value in
  let decoded = Codec.decode_from_bytes codec encoded in
  Alcotest.(check (array int)) "array roundtrip" value decoded

let test_empty_array () =
  let open Avro_simple in
  let codec = Codec.array Codec.string in
  let arr = [||] in
  let encoded = Codec.encode_to_bytes codec arr in
  let decoded = Codec.decode_from_bytes codec encoded in
  Alcotest.(check (array string)) "empty array roundtrip" arr decoded

(* Test map codec *)
let test_map_single () =
  let open Avro_simple in
  let codec = Codec.map Codec.string in
  let map = [("key", "value")] in
  let encoded = Codec.encode_to_bytes codec map in
  let decoded = Codec.decode_from_bytes codec encoded in
  Alcotest.(check int) "map has 1 entry" 1 (List.length decoded);
  let value = List.assoc "key" decoded in
  Alcotest.(check string) "value matches" "value" value

let test_map_multiple () =
  let open Avro_simple in
  let codec = Codec.map Codec.int in
  let map = [("one", 1); ("two", 2); ("three", 3)] in
  let encoded = Codec.encode_to_bytes codec map in
  let decoded = Codec.decode_from_bytes codec encoded in
  Alcotest.(check int) "map has 3 entries" 3 (List.length decoded);
  Alcotest.(check int) "one = 1" 1 (List.assoc "one" decoded);
  Alcotest.(check int) "two = 2" 2 (List.assoc "two" decoded);
  Alcotest.(check int) "three = 3" 3 (List.assoc "three" decoded)

let test_map_empty () =
  let open Avro_simple in
  let codec = Codec.map Codec.string in
  let map = [] in
  let encoded = Codec.encode_to_bytes codec map in
  let decoded = Codec.decode_from_bytes codec encoded in
  Alcotest.(check int) "empty map" 0 (List.length decoded)

let test_option_some () =
  let open Avro_simple in
  let value = Some "hello" in
  let codec = Codec.option Codec.string in
  let encoded = Codec.encode_to_bytes codec value in
  let decoded = Codec.decode_from_bytes codec encoded in
  Alcotest.(check (option string)) "option some roundtrip" value decoded

let test_option_none () =
  let open Avro_simple in
  let value = None in
  let codec = Codec.option Codec.string in
  let encoded = Codec.encode_to_bytes codec value in
  let decoded = Codec.decode_from_bytes codec encoded in
  Alcotest.(check (option string)) "option none roundtrip" value decoded

(* Blocks with a negative count: the count's absolute value is the number
   of items, and the block's size in bytes follows the count. *)
let test_array_negative_block_count () =
  let open Avro_simple in
  (* A block of -2 items (2 bytes) [1; 2], a block of 1 item [3], the end. *)
  let bytes = Bytes.of_string "\x03\x04\x02\x04\x02\x06\x00" in
  let schema = Schema.Array (Schema.Long None) in
  match Decoder.decode_with_schemas schema schema bytes with
  | Ok (Value.Array [| Value.Long 1L; Value.Long 2L; Value.Long 3L |]) -> ()
  | Ok v -> Alcotest.fail (Printf.sprintf "Expected [1; 2; 3], got %s" (Value.to_string v))
  | Error _ -> Alcotest.fail "Should succeed"

let test_map_negative_block_count () =
  let open Avro_simple in
  (* A block of -1 entry (3 bytes) {"a": 5}, the end. *)
  let bytes = Bytes.of_string "\x01\x06\x02a\x0a\x00" in
  let schema = Schema.Map (Schema.Long None) in
  match Decoder.decode_with_schemas schema schema bytes with
  | Ok (Value.Map [ ("a", Value.Long 5L) ]) -> ()
  | Ok v -> Alcotest.fail (Printf.sprintf "Expected {a: 5}, got %s" (Value.to_string v))
  | Error _ -> Alcotest.fail "Should succeed"

let test_codec_negative_block_count () =
  let open Avro_simple in
  let decoded =
    Codec.decode_from_string (Codec.array Codec.long)
      "\x03\x04\x02\x04\x02\x06\x00" in
  Alcotest.(check (array int64)) "array with negative block count"
    [| 1L; 2L; 3L |] decoded;
  let decoded =
    Codec.decode_from_string (Codec.map Codec.long) "\x01\x06\x02a\x0a\x00" in
  Alcotest.(check (list (pair string int64))) "map with negative block count"
    [ ("a", 5L) ] decoded

let () =
  let open Alcotest in
  run "Complex Types" [
    "arrays", [
      test_case "array" `Quick test_array;
      test_case "empty array" `Quick test_empty_array;
    ];
    "maps", [
      test_case "single entry" `Quick test_map_single;
      test_case "multiple entries" `Quick test_map_multiple;
      test_case "empty map" `Quick test_map_empty;
    ];
    "unions", [
      test_case "option some" `Quick test_option_some;
      test_case "option none" `Quick test_option_none;
    ];
    "negative block counts", [
      test_case "array" `Quick test_array_negative_block_count;
      test_case "map" `Quick test_map_negative_block_count;
      test_case "codec" `Quick test_codec_negative_block_count;
    ];
  ]
