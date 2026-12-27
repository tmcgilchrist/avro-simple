(** Tests for decoding malformed input *)

open Avro_simple

(** [check_fails f] checks that [f ()] raises [Failure] *)
let check_fails f () =
  match f () with
  | _ -> Alcotest.fail "expected Failure"
  | exception Failure _ -> ()

(** [check_end_of_input f] checks that [f ()] raises [Input.End_of_input] *)
let check_end_of_input f () =
  match f () with
  | _ -> Alcotest.fail "expected End_of_input"
  | exception Input.End_of_input -> ()

(** Lengths of bytes and strings: \x01 is the length -1 *)
let negative_bytes () = Codec.decode_from_string Codec.bytes "\x01abc"
let negative_string () = Codec.decode_from_string Codec.string "\x01abc"
let negative_string_decoder () =
  Decoder.decode_with_schemas (Schema.String None) (Schema.String None)
    (Bytes.of_string "\x01abc")

(** A length of max_int, followed by 3 bytes *)
let huge_length =
  let out = Output.create () in
  Output.write_long out (Int64.of_int max_int);
  Output.write_string out "abc";
  Output.contents out
let huge_bytes () = Codec.decode_from_string Codec.bytes huge_length
let huge_string () = Codec.decode_from_string Codec.string huge_length

(** Indexes of enum symbols and union branches: \x04 is the index 2,
    \x01 the index -1 *)
let enum = Schema.Enum {
  enum_name = Type_name.simple "Color";
  symbols = ["RED"; "GREEN"];
  enum_doc = None;
  enum_default = None;
  enum_aliases = [];
}
let decode_enum data () =
  Decoder.decode_with_schemas enum enum (Bytes.of_string data)
let union = Schema.Union [Schema.Null; Schema.Long None]
let decode_union data () =
  Decoder.decode_with_schemas union union (Bytes.of_string data)
let decode_codec_union data () =
  Codec.decode_from_string (Codec.union [Codec.long; Codec.long]) data

let () =
  let open Alcotest in
  run "Malformed Input" [
    "lengths", [
      test_case "negative bytes length" `Quick (check_fails negative_bytes);
      test_case "negative string length" `Quick (check_fails negative_string);
      test_case "negative length, decoder" `Quick (check_fails negative_string_decoder);
      test_case "bytes length beyond input" `Quick (check_end_of_input huge_bytes);
      test_case "string length beyond input" `Quick (check_end_of_input huge_string);
    ];
    "indexes", [
      test_case "enum index 2" `Quick (check_fails (decode_enum "\x04"));
      test_case "enum index -1" `Quick (check_fails (decode_enum "\x01"));
      test_case "union index 2" `Quick (check_fails (decode_union "\x04\x02"));
      test_case "union index -1" `Quick (check_fails (decode_union "\x01\x02"));
      test_case "codec union index 2" `Quick (check_fails (decode_codec_union "\x04\x02"));
      test_case "codec union index -1" `Quick (check_fails (decode_codec_union "\x01\x02"));
    ];
  ]
