const { By, Key, until, Builder } = require('selenium-webdriver')
const assert = require('assert')
const { buildDriver, goToHome, captureScreensFor, teardown, doUntil } = require('../../utils')
const { openConnection, getConnectionOptions } = require('../../mqtt')

const LoginPage = require('../../pageobjects/LoginPage')
const OverviewPage = require('../../pageobjects/OverviewPage')
const ConnectionsPage = require('../../pageobjects/ConnectionsPage');
const ConnectionPage = require('../../pageobjects/ConnectionPage');


describe('List MQTT connections', function () {
  let driver
  let login
  let overview
  let connectionPage
  let captureScreen
  let mqttClient

  before(async function () {
    driver = buildDriver()
    await goToHome(driver)
    login = new LoginPage(driver)
    overview = new OverviewPage(driver)
    connectionsPage = new ConnectionsPage(driver)
    connectionPage = new ConnectionPage(driver)
    captureScreen = captureScreensFor(driver, __filename)

    await login.login('management', 'guest')
    if (!await overview.isLoaded()) {
      throw new Error('Failed to login')
    }
     
  })

  it('mqtt 5.0 connection', async function () {
    mqttClient = openConnection(getConnectionOptions())

    let connected = new Promise((resolve, reject) => {
      mqttClient.on('error', function(err) {
        reject(err)
        assert.fail("Mqtt connection failed due to " + err)        
      }),
      mqttClient.on('connect', function(err2) {
        mqttClient.subscribe('selenium/qos0', {qos: 0}, function (err3) {
          if (!err3) {
            resolve("ok")
          } else {
            reject(err3)
          }
        })
      })
    })    
    assert.equal("ok", await connected)
    
    try {
      await overview.clickOnConnectionsTab()
      
      let table = await doUntil(async function() {
        return connectionsPage.getConnectionsTable()
      }, function(table) {
        return table.length > 0
      }, 6000)
      assert.equal(table[0][5], "MQTT 5-0")

      await connectionsPage.clickOnConnection(1)
      await connectionPage.isLoaded()

      const details = await connectionPage.getDetails()
      const byName = (name) => details.find((fact) => fact.name === name)

      assert.equal('management', byName('Username').value)
      assert.equal('MQTT 5-0', byName('Protocol').value)
      assert.ok(byName('Connected at').value.length > 0)
      assert.ok(byName('Keep Alive').value.length > 0)

      assert.ok(await connectionPage.isSectionDisplayed('MQTT'))
      const mqttDetails = await connectionPage.getMqttDetails()
      const mqttByName = (name) => mqttDetails.find((fact) => fact.name === name)
      assert.equal('0s', mqttByName('Session Expiry Interval').value)
      assert.equal('●', mqttByName('QoS 0 subscription registry').value)
      assert.equal('none', mqttByName('Queues').value)

      assert.ok(await connectionPage.isSectionDisplayed('Subscriptions (1)'))
      const subscriptions = await connectionPage.getSubscriptions()
      assert.equal('selenium/qos0', subscriptions[0][0])
      assert.equal('0', subscriptions[0][1])

      assert.ok(await connectionPage.isSectionNotDisplayed('Channels'))
      assert.ok(await connectionPage.isSectionNotDisplayed('Sessions'))

    } finally {
      if (mqttClient) mqttClient.end()
    }

  })

  after(async function () {    
    await teardown(driver, this, captureScreen)
  
  })
})
