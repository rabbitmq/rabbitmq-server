%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%

-module(unit_rabbit_cert_info_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("public_key/include/public_key.hrl").

all() ->
    [
     {group, parallel_tests}
    ].

groups() ->
    [
     {parallel_tests, [parallel], [
        shortest_serial_number,
        common_serial_number_length,
        max_serial_number_length,
        serial_number_is_formatted_using_uppercase_hex,
        serial_number_matches_decoded_value,
        subject_and_issuer_from_self_signed,
        subject_formats_decoded_attribute_values_as_before,
        subject_formats_non_latin1_uid_values,
        subject_formats_mixed_latin1_and_other_uid_values,
        subject_formats_non_latin1_utf8_email_values,
        sanitize_other_name_decodes_directory_strings
     ]}
    ].

shortest_serial_number(_Config) ->
    {DER, _Key} = generate_self_signed_cert("CN=ShortestSerial", 1),
    ?assertEqual("1", rabbit_cert_info:serial_number(DER)).

common_serial_number_length(_Config) ->
    Serial = 16#ABCDEF,
    {DER, _Key} = generate_self_signed_cert("CN=SerialTypical", Serial),
    ?assertEqual("ABCDEF", rabbit_cert_info:serial_number(DER)).

%% RFC 5280 permits serial numbers up to 20 octets (160 bits). Make sure
%% large serials round-trip without truncation.
max_serial_number_length(_Config) ->
    %% 20-octet serial
    Serial = 16#7FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF,
    {DER, _Key} = generate_self_signed_cert("CN=SerialLarge", Serial),
    Got = rabbit_cert_info:serial_number(DER),
    ?assertEqual("7FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF", Got).

%% The hex output must be uppercase to match common tooling (namey OpenSSL).
serial_number_is_formatted_using_uppercase_hex(_Config) ->
    {DER, _Key} = generate_self_signed_cert("CN=SerialCase", 16#deadbeef),
    Got = rabbit_cert_info:serial_number(DER),
    ?assertEqual(Got, string:uppercase(Got)),
    ?assertEqual("DEADBEEF", Got).

%% Round trips the integer value.
serial_number_matches_decoded_value(_Config) ->
    Serial = 16#0123456789ABCDEF,
    {DER, _Key} = generate_self_signed_cert("CN=SerialRoundtrip", Serial),
    Hex = rabbit_cert_info:serial_number(DER),
    ?assertEqual(Serial, list_to_integer(Hex, 16)).

subject_and_issuer_from_self_signed(_Config) ->
    {DER, _Key} = generate_self_signed_cert("SanityCheck", 7),
    Subject = rabbit_cert_info:subject(DER),
    Issuer  = rabbit_cert_info:issuer(DER),
    ?assertEqual(Subject, Issuer),
    ?assertEqual("CN=SanityCheck", Subject).

subject_formats_decoded_attribute_values_as_before(_Config) ->
    Subject = fun(Type, Value) ->
                      {DER, _Key} = generate_self_signed_cert(Type, Value, 1),
                      rabbit_cert_info:subject(DER)
              end,
    ?assertEqual("CN=\\E7\\8E\\8B\\E5\\B0\\8F\\E6\\98\\8E",
                 Subject(?'id-at-commonName', {utf8String, <<"王小明"/utf8>>})),
    ?assertEqual("CN=\\C3\\A9",
                 Subject(?'id-at-commonName', {utf8String, <<"é"/utf8>>})),
    ?assertEqual("O=Acme",
                 Subject(?'id-at-organizationName', {utf8String, <<"Acme">>})),
    ?assertEqual("EMAILADDRESS=a@x",
                 Subject(?'id-emailAddress', "a@x")).

subject_formats_non_latin1_uid_values(_Config) ->
    Subjects = subjects_on_unicode_node(
                 [uid_cert(<<"王小明"/utf8>>), uid_cert(<<"李小红"/utf8>>),
                  uid_cert(<<"Алиса"/utf8>>), uid_cert(<<"Борис"/utf8>>)]),
    assert_subjects_not_equal(Subjects).

subject_formats_mixed_latin1_and_other_uid_values(_Config) ->
    Subjects = subjects_on_unicode_node(
                 [uid_cert(<<"Ġ\x{C4}\x{A0}ab"/utf8>>), uid_cert(<<"\x{C4}\x{A0}Ġab"/utf8>>)]),
    assert_subjects_not_equal(Subjects).

subject_formats_non_latin1_utf8_email_values(_Config) ->
    Subjects = subjects_on_unicode_node(
                 [utf8_email_cert(<<"王小明@a.com"/utf8>>), utf8_email_cert(<<"李小红@a.com"/utf8>>),
                  utf8_email_cert(<<"αβ@a.com"/utf8>>), utf8_email_cert(<<"γδ@a.com"/utf8>>),
                  utf8_email_cert(<<"Ġ\x{C4}\x{A0}@a.com"/utf8>>), utf8_email_cert(<<"\x{C4}\x{A0}Ġ@a.com"/utf8>>)]),
    assert_subjects_not_equal(Subjects).

sanitize_other_name_decodes_directory_strings(_Config) ->
    ?assertEqual(<<"jdoe">>, rabbit_cert_info:sanitize_other_name(<<12, 4, "jdoe">>)),
    ?assertEqual("jdoe", rabbit_cert_info:sanitize_other_name(<<19, 4, "jdoe">>)).

%% ------------------------------------------------------------------
%% Helpers
%% ------------------------------------------------------------------

subjects_on_unicode_node(Certs) ->
    {ok, Peer, _Node} = peer:start_link(#{connection => standard_io,
                                          args => ["+pc", "unicode", "-pa" | code:get_path()]}),
    try
        [peer:call(Peer, rabbit_cert_info, subject, [DER], 30_000) || DER <- Certs]
    after
        peer:stop(Peer)
    end.

assert_subjects_not_equal(Subjects) ->
    ?assertEqual(length(Subjects), length(lists:usort(Subjects))).

uid_cert(Value) ->
    {DER, _Key} = generate_self_signed_cert({0,9,2342,19200300,100,1,1},
                                            open_type(<<12, (byte_size(Value)), Value/binary>>),
                                            1),
    DER.

utf8_email_cert(Value) ->
    Len = byte_size(Value),
    Placeholder = binary:copy(<<"x">>, Len),
    {DER, _Key} = generate_self_signed_cert(?'id-emailAddress', binary_to_list(Placeholder), 1),
    binary:replace(DER, <<22, Len, Placeholder/binary>>, <<12, Len, Value/binary>>, [global]).

-if(?OTP_RELEASE >= 28).
open_type(DER) -> {asn1_OPENTYPE, DER}.
-else.
open_type(DER) -> DER.
-endif.

generate_self_signed_cert(SubjectStr, Serial) ->
    generate_self_signed_cert(?'id-at-commonName',
                              {utf8String, list_to_binary(SubjectStr)},
                              Serial).

generate_self_signed_cert(Type, Value, Serial) ->
    Key = public_key:generate_key({namedCurve, secp256r1}),
    Subject = {rdnSequence, [[#'AttributeTypeAndValue'{
                                  type = Type,
                                  value = Value}]]},
    TBS = #'OTPTBSCertificate'{
        version = v3,
        serialNumber = Serial,
        signature = #'SignatureAlgorithm'{
            algorithm = ?'ecdsa-with-SHA256',
            parameters = asn1_NOVALUE},
        issuer = Subject,
        validity = #'Validity'{
            notBefore = {utcTime, "250101000000Z"},
            notAfter  = {utcTime, "350101000000Z"}},
        subject = Subject,
        subjectPublicKeyInfo = #'OTPSubjectPublicKeyInfo'{
            algorithm = #'PublicKeyAlgorithm'{
                algorithm = ?'id-ecPublicKey',
                parameters = {namedCurve, ?secp256r1}},
            subjectPublicKey = #'ECPoint'{point = Key#'ECPrivateKey'.publicKey}},
        extensions = []
    },
    CertDER = public_key:pkix_sign(TBS, Key),
    {CertDER, Key}.
