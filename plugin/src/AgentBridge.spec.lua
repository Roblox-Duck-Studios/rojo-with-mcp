return function()
	local Packages = script.Parent.Parent.Packages
	local Promise = require(Packages.Promise)

	local AgentBridge = require(script.Parent.AgentBridge)

	local function createBridge(overrides)
		local context = {
			enabled = true,
			requests = {},
			commands = {},
			response = {},
		}

		context.bridge = AgentBridge.new({
			isEnabled = function()
				return context.enabled
			end,
			getStatus = function()
				return { status = "NotConnected", placeName = "Place1", placeId = 0 }
			end,
			onCommand = overrides and overrides.onCommand or function(command)
				table.insert(context.commands, command)
			end,
			http = {
				jsonEncode = function(value)
					return value
				end,
				post = function(_url, body)
					table.insert(context.requests, body)
					if context.response == nil then
						return Promise.reject("ConnectFailed")
					end
					return Promise.resolve({
						json = function()
							return context.response
						end,
					})
				end,
			},
		})

		return context
	end

	it("should report the plugin's status", function()
		local context = createBridge()
		context.bridge:__poll()

		local request = context.requests[1]
		expect(request.status).to.equal("NotConnected")
		expect(request.placeName).to.equal("Place1")
		expect(request.studioId).to.be.a("string")
		expect(request.protocolVersion).to.be.a("number")
		expect(request.lastCommandId).to.equal(nil)
	end)

	it("should run a command and acknowledge it in the next poll", function()
		local context = createBridge()

		context.response = { command = { id = "abc", type = "disconnect" } }
		expect(context.bridge:__poll()).to.equal(0)
		expect(#context.commands).to.equal(1)
		expect(context.commands[1].type).to.equal("disconnect")

		context.response = {}
		context.bridge:__poll()
		expect(#context.commands).to.equal(1)
		expect(context.requests[2].lastCommandId).to.equal("abc")
	end)

	it("should not make requests while disabled", function()
		local context = createBridge()
		context.enabled = false
		context.bridge:__poll()

		expect(#context.requests).to.equal(0)
	end)

	it("should poll less often when there is no bridge", function()
		local context = createBridge()
		local activeInterval = context.bridge:__poll()

		context.response = nil
		local idleInterval = context.bridge:__poll()

		expect(idleInterval > activeInterval).to.equal(true)
	end)

	it("should acknowledge a command that errors", function()
		local context = createBridge({
			onCommand = function()
				error("oh no")
			end,
		})

		context.response = { command = { id = "abc", type = "disconnect" } }
		context.bridge:__poll()
		context.bridge:__poll()

		expect(context.requests[2].lastCommandId).to.equal("abc")
	end)
end
