%% -------------------------------------------------------------------
%%
%% This file is provided to you under the Apache License,
%% Version 2.0 (the "License"); you may not use this file
%% except in compliance with the License.  You may obtain
%% a copy of the License at
%%
%%   http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing,
%% software distributed under the License is distributed on an
%% "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
%% KIND, either express or implied.  See the License for the
%% specific language governing permissions and limitations
%% under the License.
%%
%% -------------------------------------------------------------------
-module(api_block_lists).
-behavior(riak_test).

-export([confirm/0]).

-include_lib("kernel/include/logger.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("riakc/include/riakc.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(RING_SIZE, 16).
-define(CONFIG,
    [
        {
            riak_core,
                [
                    {
                        default_bucket_props,
                        [{allow_mult, true}, {dvv_enabled, true}]
                    },
                    {
                        ssl,
                        [
                            {
                                certfile,
                                filename:join(
                                    [CertDir, "site3.basho.com/cert.pem"]
                                )
                            },
                            {
                                keyfile,
                                filename:join(
                                    [CertDir, "site3.basho.com/key.pem"]
                                )
                            },
                            {
                                cacertfile,
                                filename:join(
                                    [CertDir, "site3.basho.com/cacerts.pem"]
                                )
                            }
                        ]
                    },
                    {ring_creation_size, ?RING_SIZE},
                    {handoff_concurrency, 8},
                    {forced_ownership_handoff, 8},
                    {vnode_inactivity_timeout, 4000},
                    {vnode_management_timer, 2000}
                ]
        },
        {
            riak_kv,
                [
                    {tictacaae_active, active},
                    {anti_entropy, passive}
                ]
        }
    ]

).


confirm() ->
    application:start(crypto),
    application:start(asn1),
    application:start(public_key),
    application:start(ssl),
    application:start(ibrowse),
    
    CertDir = rt_config:get(rt_scratch_dir) ++ "/http_certs",

    %% make a bunch of crypto keys
    make_certs:rootCA(CertDir, "rootCA"),
    make_certs:endusers(CertDir, "rootCA", ["site3.basho.com", "site4.basho.com"]),

    ?LOG_INFO("Deploy four nodes in cluster"),
    Nodes = rt:build_cluster(4, ?CONFIG),
    [Node1, Node2, Node3, Node4] = Nodes,
    
    set_config(Node1, []),
    set_config(Node2, [mapreduce]),
    set_config(Node3, [list, index]),
    set_config(Node4, [aaefold]),
    rt:wait_until_transfers_complete(Nodes),

    MD = riak_test_runner:metadata(),
    {SupportQuery, Support2i} =
        case proplists:get_value(backend, MD) of
            undefined ->
                {false, false}; %% default is da 'cask
            bitcask ->
                {false, false};
            leveled ->
                {true, true};
            _ ->
                {false, true}
        end,

    ?LOG_INFO(
        "Checking SSL client OK without credentials as security not enabled"
    ),
    Opts = [{is_ssl, true}, {ssl_options, [{verify, verify_none}]}],
    CM1 = create_client(Node1, http, Opts),
    ?assertMatch(ok, rhc:ping(CM1)),
    InitObject =
        riakc_obj:new(
            <<"yolo">>, <<"no_auth">>, <<"howareyou">>, "text/plain"
        ),
    ?assertMatch(ok, rhc:put(CM1, add_index(InitObject))),
    ?assertMatch(ok, element(1, rhc:get(CM1, <<"yolo">>, <<"no_auth">>))),

    ok =
        rhc:put(
            CM1,
            riakc_obj:new(<<"MR">>, <<"lobster_roll">>, <<"16">>, "text/plain")
        ),

    ok =
        rhc:put(
            CM1,
            riakc_obj:new(<<"MR">>, <<"pickle_plate">>, <<"9">>, "text/plain")
        ),

    ok =
        rhc:put(
            CM1,
            riakc_obj:new(<<"MR">>, <<"pimms_cup">>, <<"8">>, "text/plain")
        ),

    ?LOG_INFO("Testing Node1 with empty block list"),
    ?assertMatch({ok, [{1, _}]}, map_reduce_request(rhc, CM1)),
    ?assertMatch({ok, _S0}, rhc:get_server_stats(CM1)),
    ?assertMatch({ok, [<<"MR">>, <<"yolo">>]}, rhc:aae_list_buckets(CM1, 3)),
    ?assertMatch({
        ok, [<<"MR">>, <<"yolo">>]},
        sort(rhc:list_buckets(CM1))
    ),
    ?assertMatch({ok, [<<"no_auth">>]}, rhc:list_keys(CM1, <<"yolo">>)),
    case SupportQuery of
        true ->
            ?assertMatch({ok, {keys, [<<"no_auth">>]}}, query_api(CM1));
        false ->
            ok
    end,
    case Support2i of
        true ->
            ?assertMatch({ok, _}, query_2i(rhc, CM1));
        false ->
            ok
    end,

    ?LOG_INFO("Testing Node1 with empty block-list - PB"),
    
    ?assertMatch({ok, [{1, _}]}, map_reduce_request(rhc, CM1)),
    PBC1 = create_client(Node1, pb),
    ?assertMatch({ok, [{1, _}]}, map_reduce_request(riakc_pb_socket, PBC1)),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        riakc_pb_socket:aae_list_buckets(PBC1, 3)
    ),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        sort(riakc_pb_socket:list_buckets(PBC1))
    ),
    case Support2i of
        true ->
            ?assertMatch({ok, _}, query_2i(riakc_pb_socket, PBC1));
        false ->
            ok
    end,

    ?LOG_INFO("Testing Node2 - blocks mapreduce"),
    CM2 = create_client(Node2, http, Opts),
    ?assertMatch({error, {"403", _}}, map_reduce_request(rhc, CM2)),
    ?assertMatch({ok, _S0}, rhc:get_server_stats(CM2)),
    ?assertMatch({ok, [<<"MR">>, <<"yolo">>]}, rhc:aae_list_buckets(CM2, 3)),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        sort(rhc:list_buckets(CM2))
    ),
    ?assertMatch({ok, [<<"no_auth">>]}, rhc:list_keys(CM2, <<"yolo">>)),
    case SupportQuery of
        true ->
            ?assertMatch({ok, {keys, [<<"no_auth">>]}}, query_api(CM2));
        false ->
            ok
    end,
    case Support2i of
        true ->
            ?assertMatch({ok, _}, query_2i(rhc, CM2));
        false ->
            ok
    end,
    ?LOG_INFO("Testing Node2 - blocks mapreduce - PB"),
    PBC2 = create_client(Node2, pb),
    ?assertMatch(
        {
            error,
            <<"Security not enabled; service riak_kv_pb_mapred blocked.">>
        },
        map_reduce_request(riakc_pb_socket, PBC2)
    ),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        riakc_pb_socket:aae_list_buckets(PBC2, 3)
    ),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        sort(riakc_pb_socket:list_buckets(PBC2, 3))
    ),
    case Support2i of
        true ->
            ?assertMatch({ok, _}, query_2i(riakc_pb_socket, PBC2));
        false ->
            ok
    end,

    ?LOG_INFO("Testing Node3 - blocks list and index"),
    CM3 = create_client(Node3, http, Opts),
    ?assertMatch({ok, [{1, _}]}, map_reduce_request(rhc, CM3)),
    ?assertMatch({ok, _S0}, rhc:get_server_stats(CM3)),
    ?assertMatch({ok, [<<"MR">>, <<"yolo">>]}, rhc:aae_list_buckets(CM3, 3)),
    ?assertMatch({error, {"403", _}}, rhc:list_buckets(CM3)),
    ?assertMatch({error, {"403", _}}, rhc:list_keys(CM3, <<"yolo">>)),
    case SupportQuery of
        true ->
            ?assertMatch(
                {error, <<"Request blocked on this API">>},
                query_api(CM3)
            );
        false ->
            ok
    end,
    case Support2i of
        true ->
            ?assertMatch({error, {"403", _}}, query_2i(rhc, CM3));
        false ->
            ok
    end,
    ?LOG_INFO("Testing Node3 - blocks list and index - pb"),
    PBC3 = create_client(Node3, pb),
    ?assertMatch({ok, [{1, _}]},  map_reduce_request(riakc_pb_socket, PBC3)),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        riakc_pb_socket:aae_list_buckets(PBC3, 3)
    ),
    ?assertMatch(
        {
            error,
            <<"Security not enabled; service riak_kv_pb_bucket blocked.">>
        },
        sort(riakc_pb_socket:list_buckets(PBC3))
    ),
    case Support2i of
        true ->
            ?assertMatch(
                {
                    error,
                    << 
                        "Security not enabled;"
                        " service riak_kv_pb_index blocked."
                    >>
                },
                query_2i(riakc_pb_socket, PBC3)
            );
        false ->
            ok
    end,

    ?LOG_INFO("Testing Node4 - blocks aaefold"),
    CM4 = create_client(Node4, http, Opts),
    ?assertMatch({ok, [{1, _}]}, map_reduce_request(rhc, CM4)),
    ?assertMatch({ok, _S0}, rhc:get_server_stats(CM4)),
    ?assertMatch(
        {
            error,
            {ok, "403", _Hdrs, <<"Request blocked on this API">>}
        },
        rhc:aae_list_buckets(CM4, 3)
    ),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        sort(rhc:list_buckets(CM4))
    ),
    ?assertMatch({ok, [<<"no_auth">>]}, rhc:list_keys(CM4, <<"yolo">>)),
    case SupportQuery of
        true ->
            ?assertMatch({ok, {keys, [<<"no_auth">>]}}, query_api(CM4));
        false ->
            ok
    end,
    case Support2i of
        true ->
            ?assertMatch({ok, _}, query_2i(rhc, CM4));
        false ->
            ok
    end,

    ?LOG_INFO("Testing Node4 - blocks aaefold - PB"),
    PBC4 = create_client(Node4, pb),
    ?assertMatch({ok, [{1, _}]},  map_reduce_request(riakc_pb_socket, PBC4)),
    ?assertMatch(
        {
            error,
            <<"Security not enabled; service riak_kv_pb_aaefold blocked.">>
        },
        riakc_pb_socket:aae_list_buckets(PBC4, 3)
    ),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        sort(riakc_pb_socket:list_buckets(PBC4))
    ),
    case Support2i of
        true ->
            ?assertMatch(
                {ok, _},
                query_2i(riakc_pb_socket, PBC4)
            );
        false ->
            ok
    end,

    ?LOG_INFO("Restest node 4 - using http"),
    CM4P = create_client(Node4, http),
    ?assertMatch({ok, [{1, _}]}, map_reduce_request(rhc, CM4P)),
    ?assertMatch({ok, _S0}, rhc:get_server_stats(CM4P)),
    ?assertMatch(
        {
            error,
            {ok, "403", _Hdrs, <<"Request blocked on this API">>}
        },
        rhc:aae_list_buckets(CM4P, 3)
    ),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        sort(rhc:list_buckets(CM4P))
    ),
    ?assertMatch({ok, [<<"no_auth">>]}, rhc:list_keys(CM4P, <<"yolo">>)),
    case SupportQuery of
        true ->
            ?assertMatch({ok, {keys, [<<"no_auth">>]}}, query_api(CM4P));
        false ->
            ok
    end,
    case Support2i of
        true ->
            ?assertMatch({ok, _}, query_2i(rhc, CM4P));
        false ->
            ok
    end,

    ?LOG_INFO("Enabling Security"),
    ok = erpc:call(Node1, riak_core_console, security_enable, [[]]),
    ?LOG_INFO("Creating user"),
    Username = "test_user",
    %% grant the user credentials
    ok = 
        erpc:call(
            Node1,
            riak_core_console,
            add_user,
            [[Username]]
        ),

    ?LOG_INFO("Setting trust mode on user"),
    %% trust anyone from this host
    {ok, [{IP0, _Port0}]} =
        erpc:call(Node1, application, get_env, [riak_api, http]),
    MyIP =
        case IP0 of
            "127.0.0.1" ->
                IP0;
            _ ->
                {ok, Hostname} = inet:gethostname(),
                {ok, A0} = inet:getaddr(Hostname, inet),
                inet:ntoa(A0)
        end,
    ?LOG_INFO("MyIP is ~s", [MyIP]),
    ok = 
        erpc:call(
            Node1,
            riak_core_console,
            add_source,
            [[Username, MyIP++"/32", "trust"]]
        ),
    ok = grant(Node1, Username, "riak_kv.mapreduce"),
    ok = grant(Node1, Username, "riak_kv.index"),
    ok = grant(Node1, Username, "riak_kv.list_keys"),
    ok = grant(Node1, Username, "riak_kv.list_buckets"),
    

    ?LOG_INFO("Re-testing Node2 - no longer blocks mapreduce"),
    CM2C =
        create_client(
            Node2,
            http,
            Opts ++ [{credentials, Username, "null"}]
        ),
    ?LOG_INFO("Test what was previously allowed"),
    ?assertMatch({ok, _S0}, rhc:get_server_stats(CM2C)),
    ?assertMatch({ok, [<<"MR">>, <<"yolo">>]}, rhc:aae_list_buckets(CM2C, 3)),
    ?assertMatch({
        ok, [<<"MR">>, <<"yolo">>]},
        sort(rhc:list_buckets(CM2C))
    ),
    ?assertMatch({ok, [<<"no_auth">>]}, rhc:list_keys(CM2C, <<"yolo">>)),
    case SupportQuery of
        true ->
            ?assertMatch({ok, {keys, [<<"no_auth">>]}}, query_api(CM2C));
        false ->
            ok
    end,
    case Support2i of
        true ->
            ?assertMatch({ok, _}, query_2i(rhc, CM2C));
        false ->
            ok
    end,
    ?LOG_INFO("Test what should no be permitted as security enabled"),
    ?assertMatch({ok, [{1, _}]}, map_reduce_request(rhc, CM2C)),

    ?LOG_INFO("Re-testing Node2 - no longer blocks mapreduce - pb"),
    PB2C =
        create_client(
            Node2,
            pb,
            [
                {credentials, list_to_binary(Username), "null"},
                {cacertfile, filename:join([CertDir, "rootCA/cert.pem"])}
            ]
        ),
    ?LOG_INFO("Test what was previously allowed"),
    ?assertMatch(
        {ok, [<<"MR">>, <<"yolo">>]},
        riakc_pb_socket:aae_list_buckets(PB2C, 3)
    ),
    ?assertMatch({
        ok, [<<"MR">>, <<"yolo">>]},
        sort(riakc_pb_socket:list_buckets(PB2C))
    ),
    ?assertMatch({ok, [<<"no_auth">>]}, riakc_pb_socket:list_keys(PB2C, <<"yolo">>)),
    case Support2i of
        true ->
            ?assertMatch({ok, _}, query_2i(riakc_pb_socket, PB2C));
        false ->
            ok
    end,
    ?LOG_INFO("Test what should no be permitted as security enabled"),
    ?assertMatch({ok, [{1, _}]}, map_reduce_request(riakc_pb_socket, PB2C)),

    riakc_pb_socket:stop(PBC1),
    riakc_pb_socket:stop(PBC2),
    riakc_pb_socket:stop(PBC3),
    riakc_pb_socket:stop(PBC4),
    riakc_pb_socket:stop(PB2C),

    pass.

map_reduce_request(Mod, Rhc) ->
    Mod:mapred_bucket(
        Rhc,
        <<"MR">>, 
        [
            {
                map,
                {
                    modfun,
                    riak_kv_mapreduce,
                    map_object_value
                },
                undefined,
                false
            },
            {
                reduce,
                {
                    modfun,
                    riak_kv_mapreduce,
                    reduce_set_union
                },
                undefined,
                true
            }
        ]
    ).


set_config(Node, BlockList) ->
    [{http, {IP, Port}}|_] = rt:connection_info(Node),
    rt:update_app_config(
        Node,
        [
            {riak_api, [{https, [{IP, Port+1000}]}]},
            {riak_kv, [{api_block_list, BlockList}]}
        ]
    ),
    rt:wait_until_pingable(Node),
    rt:wait_for_service(Node, riak_kv).

%% @doc
%% ibrowse pools connections by default - so you might not be testing the
%% details you think you're testing.  So stop and start ibrowse before creating
%% each client.
create_client(Node, http) ->
    rt:httpc(Node);
create_client(Node, pb) ->
    rt:pbc(Node).

create_client(Node, http, Options) ->
    {ok, [{IP, Port}]} =
        erpc:call(Node, application, get_env, [riak_api, https]),
    application:stop(ibrowse),
    application:start(ibrowse),
    rhc:create(IP, Port, "riak", Options);
create_client(Node, pb, Options) ->
    rt:pbc(Node, Options).

add_index(Obj) ->
    MD = riakc_obj:get_metadata(Obj),
    NewMD =
        riakc_obj:add_secondary_index(
            MD,
            {{binary_index, "test_index"}, [<<"A">>, <<"B">>]}
        ),
    riakc_obj:update_metadata(Obj, NewMD).

query_api(Client) ->
    rhc:range_query(
        Client,
        <<"yolo">>,
        <<"test_index_bin">>,
        {<<"A">>, <<"A~">>}
    ).

query_2i(Mod, Client) ->
    Mod:get_index(
        Client, 
        <<"yolo">>,
        {binary_index, "test_index"},
        <<"A">>
    ).


sort({ok, L}) ->
    {ok, lists:sort(L)};
sort(R) ->
    R.

grant(Node, Username, Permission) ->
    ok = 
        erpc:call(
            Node,
            riak_core_console,
            grant,
            [[Permission, "on", "default", "to", Username]]
        ).