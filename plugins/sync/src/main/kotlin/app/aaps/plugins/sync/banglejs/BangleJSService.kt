package app.aaps.plugins.sync.banglejs

import android.app.Service
import android.content.Intent
import android.os.Binder
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import app.aaps.core.data.model.GV
import app.aaps.core.interfaces.db.PersistenceLayer
import app.aaps.core.interfaces.db.ProcessedTbrEbData
import app.aaps.core.interfaces.iob.IobCobCalculator
import app.aaps.core.interfaces.logging.AAPSLogger
import app.aaps.core.interfaces.logging.LTag
import app.aaps.core.interfaces.notifications.NotificationHolder
import app.aaps.core.interfaces.profile.ProfileFunction
import app.aaps.core.interfaces.rx.AapsSchedulers
import app.aaps.core.interfaces.rx.bus.RxBus
import app.aaps.core.interfaces.rx.events.EventLoopUpdateGui
import app.aaps.core.interfaces.rx.events.EventMobileToWear
import app.aaps.core.interfaces.rx.events.EventNewBG
import app.aaps.core.interfaces.rx.weardata.EventData
import app.aaps.core.interfaces.utils.DecimalFormatter
import app.aaps.core.keys.interfaces.Preferences
import app.aaps.core.objects.extensions.round
import dagger.android.AndroidInjection
import io.reactivex.rxjava3.disposables.CompositeDisposable
import io.reactivex.rxjava3.kotlin.plusAssign
import org.json.JSONObject
import org.json.JSONArray
import java.util.concurrent.TimeUnit
import javax.inject.Inject
import app.aaps.core.objects.extensions.convertedToAbsolute

class BangleJSService : Service() {

    @Inject lateinit var rxBus: RxBus
    @Inject lateinit var aapsSchedulers: AapsSchedulers
    @Inject lateinit var aapsLogger: AAPSLogger
    @Inject lateinit var notificationHolder: NotificationHolder
    @Inject lateinit var preferences: Preferences
    @Inject lateinit var decimalFormatter: DecimalFormatter
    @Inject lateinit var iobCobCalculator: IobCobCalculator
    @Inject lateinit var persistenceLayer: PersistenceLayer
    @Inject lateinit var profileFunction: ProfileFunction
    @Inject lateinit var processedTbrEbData: ProcessedTbrEbData

    private val disposable = CompositeDisposable()
    private val binder = LocalBinder()
    private val mainHandler = Handler(Looper.getMainLooper())

    inner class LocalBinder : Binder() {
        fun getService(): BangleJSService = this@BangleJSService
    }
    override fun onBind(intent: Intent?): IBinder = binder

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        aapsLogger.debug(LTag.BANGLEJS, "Service received a service intent.")
        return START_STICKY
    }

    override fun onCreate() {
        AndroidInjection.inject(this)
        super.onCreate()
        startForeground(NOTIFICATION_ID, notificationHolder.notification)
        aapsLogger.debug(LTag.BANGLEJS, "BangleJSService created and listening.")

        disposable.clear()

        disposable += rxBus
            .toObservable(EventMobileToWear::class.java)
            .observeOn(aapsSchedulers.io)
            .subscribe({ event ->
                           val payload = event.payload
                           aapsLogger.debug(LTag.BANGLEJS, "Caught EventMobileToWear. Forwarding payload: ${payload.javaClass.simpleName}")
                           forwardEventToDevice(payload)
                       }, { error ->
                           aapsLogger.error(LTag.BANGLEJS, "Error in EventMobileToWear subscription", error)
                       })

        disposable += rxBus
            .toObservable(EventLoopUpdateGui::class.java)
            .throttleLast(5, TimeUnit.MINUTES, aapsSchedulers.io)
            .observeOn(aapsSchedulers.io)
            .subscribe({
                           aapsLogger.debug(LTag.BANGLEJS, "Loop update triggered. Sending full history.")
                           sendHistoryToWatch(null)
                       }, { error ->
                           aapsLogger.error(LTag.BANGLEJS, "Error in EventLoopUpdateGui subscription", error)
                       })

        disposable += rxBus
            .toObservable(EventNewBG::class.java)
            .observeOn(aapsSchedulers.io)
            .subscribe({ event ->
                           aapsLogger.debug(LTag.BANGLEJS, "Caught EventNewBG. Sending to watch.")
                           sendCurrentBgToWatch(event)
                       }, { error ->
                           aapsLogger.error(LTag.BANGLEJS, "Error in EventNewBG subscription", error)
                       })
    }

    private fun forwardEventToDevice(event: EventData) {
        when (event) {
            is EventData.GraphData -> sendHistoryToWatch("graphdata")
            is EventData.TreatmentData -> sendHistoryToWatch("treatments")
            is EventData.ConfirmAction -> sendConfirmAction(event)
            else -> {
                aapsLogger.debug(LTag.BANGLEJS, "Skipping unsupported EventData type: ${event.javaClass.simpleName}")
            }
        }
    }

    private fun sendCurrentBgToWatch(bg: EventNewBG) {
        aapsLogger.debug(LTag.BANGLEJS, "Sending BG to watch: ${bg.javaClass.simpleName}")

        val now = System.currentTimeMillis()
        val fifteenMinutesAgo = now - TimeUnit.MINUTES.toMillis(15)
        val glucoseHistory = persistenceLayer.getBgReadingsDataFromTime(fifteenMinutesAgo, true).blockingGet()

        if (glucoseHistory.isEmpty()) {
            aapsLogger.warn(LTag.BANGLEJS, "Queried for recent BG but found none.")
            return
        }

        val e = glucoseHistory.last()
        var fiveMinDiff = 0.0
        for (i in glucoseHistory.size - 1 downTo 0) {
            if (glucoseHistory[i].timestamp < e.timestamp - 241000) {
                fiveMinDiff = e.value - glucoseHistory[i].value
                break
            }
        }

        val cobInfo = iobCobCalculator.getCobInfo("Wizard wear")
        if (cobInfo.displayCob == null) {
            aapsLogger.warn(LTag.BANGLEJS, "No current COB found.")
            return
        }

        var currentBasal = "---"
        val profile = profileFunction.getProfile(now)
        if (profile == null) {
            aapsLogger.warn(LTag.BANGLEJS, "No profile found at timestamp $now, skipping basal point.")
        } else {
            val activeTempBasal = processedTbrEbData.getTempBasalIncludingConvertedExtended(now)
            currentBasal = String.format("%.2f", activeTempBasal?.convertedToAbsolute(now, profile) ?: profile.getBasal(now))
        }

        val bolusIob = iobCobCalculator.calculateIobFromBolus().round()
        val basalIob = iobCobCalculator.calculateIobFromTempBasalsIncludingConvertedExtended().round()
        val iobSum = decimalFormatter.to2Decimal(bolusIob.iob + basalIob.basaliob)

        val dataObject = JSONObject().apply {
            put("type", "status")
            put("ts", e.timestamp)
            put("sgv", e.value)
            put("trend", e.trendArrow)
            put("delta", fiveMinDiff)
            put("iob", iobSum)
            put("cob", cobInfo.displayCob)
            put("basal", currentBasal)
        }

        sendObjectToWatchQueue(dataObject)
    }

    private fun sendConfirmAction(action: EventData.ConfirmAction) {
        aapsLogger.debug(LTag.BANGLEJS, "Sending action to watch: ${action.title}")

        val jsonEvent = JSONObject().apply {
            put("type", "confirmAction")
            put("eventType", "ConfirmAction")
            put("title", action.title)
            val message = action.message.replace("\"", "").replace("\n", "<br/>")
            put("message", message)

            action.returnCommand?.let { returnCmd ->
                when (returnCmd) {
                    is EventData.ActionBolusConfirmed -> {
                        val returnCmdJson = JSONObject().apply {
                            put("insulin", returnCmd.insulin)
                            put("carbs", returnCmd.carbs)
                        }
                        put("returnCommandType", "ActionBolusConfirmed")
                        put("returnCommandJson", returnCmdJson)
                    }
                    is EventData.ActionProfileSwitchConfirmed -> {
                        val returnCmdJson = JSONObject().apply {
                            put("percentage", returnCmd.percentage)
                            put("timeShift", returnCmd.timeShift)
                            put("duration", returnCmd.duration)
                        }
                        put("returnCommandType", "ActionProfileSwitchConfirmed")
                        put("returnCommandJson", returnCmdJson)
                    }
                    is EventData.ActionTempTargetConfirmed -> {
                        val returnCmdJson = JSONObject().apply {
                            put("duration", returnCmd.duration)
                            put("low", returnCmd.low)
                            put("high", returnCmd.high)
                            put("isMgdl", returnCmd.isMgdl)
                        }
                        put("returnCommandType", "ActionTempTargetConfirmed")
                        put("returnCommandJson", returnCmdJson)
                    }
                    else -> {
                        aapsLogger.debug(LTag.BANGLEJS, "Unknown ConfirmAction. Not sending to watch: ${action.title}")
                        return
                    }
                }
            }
        }

        sendObjectToWatchQueue(jsonEvent)
    }

    private fun sendHistoryToWatch(t: String?) {
        val now = System.currentTimeMillis()
        val startTime = now - TimeUnit.MINUTES.toMillis(90)

        if (t == null || t == "graphdata") {
            val glucoseHistory = persistenceLayer.getBgReadingsDataFromTime(startTime, true).blockingGet()
            if (!glucoseHistory.isNullOrEmpty()) {
                val fiveMinHistory = mutableListOf<GV>()
                val moreThanFourMinutes = 271_000L

                var lastAddedTimestamp = glucoseHistory[0].timestamp
                fiveMinHistory.add(glucoseHistory[0])

                for (i in 1 until glucoseHistory.size) {
                    val currentGlucose = glucoseHistory[i]
                    if (currentGlucose.timestamp >= lastAddedTimestamp + moreThanFourMinutes) {
                        fiveMinHistory.add(currentGlucose)
                        lastAddedTimestamp = currentGlucose.timestamp
                    }
                }

                val tsList = JSONArray()
                val sgvList = JSONArray()
                fiveMinHistory.forEach { reading ->
                    tsList.put(reading.timestamp)
                    sgvList.put(reading.value)
                }

                val bgObject = JSONObject().apply {
                    put("type", "history_bg")
                    put("ts", tsList)
                    put("sgv", sgvList)
                }
                sendObjectToWatchQueue(bgObject)
            }
        }

        // Stagger treatment pipelines to protect watch hardware serial boundaries
        if (t == null || t == "treatments") {
            mainHandler.postDelayed({
                                        executeTreatmentsSync(startTime, now)
                                    }, 500)
        }
    }

    private fun executeTreatmentsSync(startTime: Long, now: Long) {
        val insulinTreatments = persistenceLayer.getBolusesFromTimeToTime(startTime, now, true)
        val insTsList = JSONArray()
        val insAmountList = JSONArray()
        insulinTreatments.forEach { treatment ->
            insTsList.put(treatment.timestamp)
            insAmountList.put(treatment.amount)
        }
        val insulinObject = JSONObject().apply {
            put("type", "history_insulin")
            put("ts", insTsList)
            put("amount", insAmountList)
        }
        sendObjectToWatchQueue(insulinObject)

        val carbsTreatments = persistenceLayer.getCarbsFromTimeToTimeExpanded(startTime, now, true)
        val carbsTsList = JSONArray()
        val carbsAmountList = JSONArray()
        carbsTreatments.forEach { treatment ->
            carbsTsList.put(treatment.timestamp)
            carbsAmountList.put(treatment.amount)
        }
        val carbsObject = JSONObject().apply {
            put("type", "history_carbs")
            put("ts", carbsTsList)
            put("amount", carbsAmountList)
        }
        sendObjectToWatchQueue(carbsObject)

        // BASAL HISTORY COMPRESSION: Parallel arrays with step deduplication
        val timeStep = TimeUnit.MINUTES.toMillis(1)
        var lastRate: Double? = null
        val basalTsList = JSONArray()
        val basalRateList = JSONArray()

        for (timestamp in startTime..now step timeStep) {
            val profile = profileFunction.getProfile(timestamp) ?: continue
            val activeTempBasal = processedTbrEbData.getTempBasalIncludingConvertedExtended(timestamp)
            val currentRate = activeTempBasal?.convertedToAbsolute(timestamp, profile) ?: profile.getBasal(timestamp)
            val roundedRate = decimalFormatter.to3Decimal(currentRate).toDouble()

            if (lastRate == null || roundedRate != lastRate) {
                basalTsList.put(timestamp)
                basalRateList.put(roundedRate)
                lastRate = roundedRate
            }
        }

        val basalsObject = JSONObject().apply {
            put("type", "history_basal")
            put("ts", basalTsList)
            put("rate", basalRateList)
        }
        sendObjectToWatchQueue(basalsObject)
    }

    /*private fun sendObjectToWatchQueue(obj: JSONObject) {
        val rawJson = obj.toString().replace("\n", "")
        val escapedJson = rawJson.replace("\\", "\\\\").replace("\"", "\\\"")

        // Cap queue to 15 items to prevent heap fragmentation and watchdog timeouts
        val jsPayload = ";(function(){" +
            "global.aapsQueue=global.aapsQueue||[];" +
            "global.aapsQueue.push(JSON.parse(\"$escapedJson\"));" +
            "while(global.aapsQueue.length>15){global.aapsQueue.shift();}" +
            "if(typeof global.onAapsUpdate==='function'){global.onAapsUpdate();}" +
            "})();\n"

        sendJsCommandHelper(jsPayload)
    }*/

    /* version without JSON.parse: */
    private fun sendObjectToWatchQueue(obj: JSONObject) {
        // 1. Convert to string and remove newlines
        val rawJson = obj.toString().replace("\n", "")

        // 2. Pass directly as a JS literal (no JSON.parse, no quote-escaping needed)
        val jsPayload = ";(function(){" +
            "global.aapsQueue=global.aapsQueue||[];" +
            "global.aapsQueue.push($rawJson);" +
            "while(global.aapsQueue.length>15){global.aapsQueue.shift();}" +
            "if(typeof global.onAapsUpdate==='function'){global.onAapsUpdate();}" +
            "})();\n"

        sendJsCommandHelper(jsPayload)
    }

    private fun sendJsCommandHelper(command: String) {
        try {
            val intent = Intent("com.banglejs.uart.tx")
            // \u0010 suppresses REPL echoing on Espruino to avoid loopback chatter
            intent.putExtra("line", "\u0010$command")
            sendBroadcast(intent)
            aapsLogger.debug(LTag.BANGLEJS, "Sent JS command payload to RAM queue.")
        } catch (e: Exception) {
            aapsLogger.error(LTag.BANGLEJS, "Failed to broadcast JS command", e)
        }
    }

    override fun onDestroy() {
        disposable.clear()
        mainHandler.removeCallbacksAndMessages(null)
        super.onDestroy()
        aapsLogger.debug(LTag.BANGLEJS, "BangleJSService destroyed.")
    }

    companion object {
        private const val NOTIFICATION_ID = 457
    }
}