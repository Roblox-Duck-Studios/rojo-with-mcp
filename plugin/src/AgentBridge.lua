--[[
	Lets AI agents control the plugin through `rojo mcp`.

	Plugins can't receive requests, so this polls a bridge that `rojo mcp` hosts
	on this machine, reporting the plugin's status and picking up commands. See
	`src/mcp/bridge.rs` for the other side.
]]

local HttpService = game:GetService("HttpService")

local Packages = script.Parent.Parent.Packages
local Http = require(Packages.Http)
local Log = require(Packages.Log)

-- Must match the constants in `src/mcp/bridge.rs`.
local BRIDGE_PORT = 34871
local PROTOCOL_VERSION = 1

-- How long to wait between polls when there is a bridge. HttpService's limit of
-- 500 requests per minute is shared with everything else in Studio.
local ACTIVE_INTERVAL = 1
-- How long to wait between looking for a bridge. Must be shorter than
-- `DISCOVERY_TIME` in `src/mcp/tools.rs`.
local IDLE_INTERVAL = 3

export type Status = {
	status: "NotConnected" | "Connecting" | "Confirming" | "Connected" | "Error",
	placeName: string,
	placeId: number,
	projectName: string?,
	address: string?,
	sessionId: string?,
	error: string?,
}

export type Command =
	{
		id: string,
		type: "connect",
		port: number,
		sessionId: string,
	}
	| {
		id: string,
		type: "disconnect",
	}

local AgentBridge = {}
AgentBridge.__index = AgentBridge

function AgentBridge.new(
	options: {
		isEnabled: () -> boolean,
		getStatus: () -> Status,
		onCommand: (Command) -> (),
		-- Replaced in tests
		http: any?,
	}
)
	return setmetatable({
		__isEnabled = options.isEnabled,
		__getStatus = options.getStatus,
		__onCommand = options.onCommand,
		__http = options.http or Http,
		-- Distinguishes this Studio window from others, even when they have the
		-- same place open.
		__studioId = HttpService:GenerateGUID(false),
		__lastCommandId = nil,
		__thread = nil,
	}, AgentBridge)
end

function AgentBridge:start()
	if self.__thread ~= nil then
		return
	end

	self.__thread = task.spawn(function()
		while true do
			task.wait(self:__poll())
		end
	end)
end

function AgentBridge:stop()
	if self.__thread ~= nil then
		task.cancel(self.__thread)
		self.__thread = nil
	end
end

--[[
	Polls the bridge once, running a command if there is one. Returns how long to
	wait before polling again.
]]
function AgentBridge:__poll(): number
	if not self.__isEnabled() then
		return IDLE_INTERVAL
	end

	local request = table.clone(self.__getStatus())
	request.protocolVersion = PROTOCOL_VERSION
	request.studioId = self.__studioId
	request.lastCommandId = self.__lastCommandId

	local success, response = self.__http
		.post(string.format("http://localhost:%d/bridge/poll", BRIDGE_PORT), self.__http.jsonEncode(request))
		:andThen(function(httpResponse)
			return httpResponse:json()
		end)
		:await()

	if not success or type(response) ~= "table" then
		-- Usually this just means that no agent is running.
		return IDLE_INTERVAL
	end

	local command = response.command
	if command == nil or not self.__isEnabled() then
		return ACTIVE_INTERVAL
	end

	Log.debug("Received command from agent: {:?}", command)

	-- An error must not stop us from polling, or agents couldn't reach this
	-- Studio again until the plugin is reloaded.
	local ok, err = pcall(self.__onCommand, command)
	if not ok then
		-- Not Log.error, since that throws
		Log.warn("Error while running command from agent: {}", tostring(err))
	end
	self.__lastCommandId = command.id

	-- An agent is waiting for the result, so report it right away.
	return 0
end

return AgentBridge
