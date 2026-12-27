(** Tests for the item counts of array and map blocks *)

open Avro_simple

(** [check_end_of_input f] checks that [f ()] raises [Input.End_of_input]
    and allocates less than 1 MB *)
let check_end_of_input f () =
  let before = Gc.allocated_bytes () in
  let result = match f () with _ -> None | exception e -> Some e in
  let allocated = Gc.allocated_bytes () -. before in
  begin match result with
  | Some Input.End_of_input -> ()
  | Some e -> Alcotest.fail ("expected End_of_input, got " ^ Printexc.to_string e)
  | None -> Alcotest.fail "expected End_of_input"
  end;
  if allocated > 1e6 then
    Alcotest.fail (Printf.sprintf "%.0f bytes allocated" allocated)

(** [block count items] is a block of [count] items, followed by [items] and
    by the end of the input *)
let block count items =
  let out = Output.create () in
  Output.write_long out count;
  Output.contents out ^ items

let longs = Schema.Array (Schema.Long None)
let decode_longs data () =
  Decoder.decode_with_schemas longs longs (Bytes.of_string data)
let decode_codec_longs data () =
  Codec.decode_from_string (Codec.array Codec.long) data

let map = Schema.Map (Schema.Long None)
let decode_map data () =
  Decoder.decode_with_schemas map map (Bytes.of_string data)
let decode_codec_map data () =
  Codec.decode_from_string (Codec.map Codec.long) data

(** A block of a million longs, with a single one in the input *)
let million = block 1_000_000L "\x02"

(** A block of 2^62 items *)
let huge = block 0x4000_0000_0000_0000L "\x02"
let huge_map = block 0x4000_0000_0000_0000L "\x02a\x02"

(** Test items encoded in no byte: more items than bytes left *)
let test_array_of_nulls () =
  let data = block 5L "" ^ "\x00" in
  let schema = Schema.Array Schema.Null in
  begin match Decoder.decode_with_schemas schema schema (Bytes.of_string data) with
  | Ok (Value.Array items) ->
      Alcotest.(check int) "decoder" 5 (Array.length items)
  | Ok v -> Alcotest.fail (Printf.sprintf "Expected an array, got %s" (Value.to_string v))
  | Error _ -> Alcotest.fail "Should succeed"
  end;
  let items = Codec.decode_from_string (Codec.array Codec.null) data in
  Alcotest.(check int) "codec" 5 (Array.length items)

let () =
  let open Alcotest in
  run "Block Counts" [
    "arrays", [
      test_case "count beyond input" `Quick (check_end_of_input (decode_longs million));
      test_case "count beyond input, codec" `Quick
        (check_end_of_input (decode_codec_longs million));
      test_case "huge count" `Quick (check_end_of_input (decode_longs huge));
      test_case "huge count, codec" `Quick (check_end_of_input (decode_codec_longs huge));
      test_case "items in no byte" `Quick test_array_of_nulls;
    ];
    "maps", [
      test_case "huge count" `Quick (check_end_of_input (decode_map huge_map));
      test_case "huge count, codec" `Quick (check_end_of_input (decode_codec_map huge_map));
    ];
  ]
