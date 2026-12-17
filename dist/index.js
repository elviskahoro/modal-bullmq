"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.modalRpc = exports.ModalStore = exports.MemoryStore = exports.Worker = exports.DelayedError = exports.UnrecoverableError = exports.setDefaultStore = exports.Job = exports.Queue = void 0;
var queue_js_1 = require("./queue.js");
Object.defineProperty(exports, "Queue", { enumerable: true, get: function () { return queue_js_1.Queue; } });
Object.defineProperty(exports, "Job", { enumerable: true, get: function () { return queue_js_1.Job; } });
Object.defineProperty(exports, "setDefaultStore", { enumerable: true, get: function () { return queue_js_1.setDefaultStore; } });
Object.defineProperty(exports, "UnrecoverableError", { enumerable: true, get: function () { return queue_js_1.UnrecoverableError; } });
Object.defineProperty(exports, "DelayedError", { enumerable: true, get: function () { return queue_js_1.DelayedError; } });
var worker_js_1 = require("./worker.js");
Object.defineProperty(exports, "Worker", { enumerable: true, get: function () { return worker_js_1.Worker; } });
var memoryStore_js_1 = require("./memoryStore.js");
Object.defineProperty(exports, "MemoryStore", { enumerable: true, get: function () { return memoryStore_js_1.MemoryStore; } });
var modalStore_js_1 = require("./modalStore.js");
Object.defineProperty(exports, "ModalStore", { enumerable: true, get: function () { return modalStore_js_1.ModalStore; } });
Object.defineProperty(exports, "modalRpc", { enumerable: true, get: function () { return modalStore_js_1.modalRpc; } });
const queue_js_2 = require("./queue.js");
const modalStore_js_2 = require("./modalStore.js");
// Opt in without code changes: MODAL_BULLMQ=modal makes every Queue/Worker use the Modal coordinator.
if (process.env.MODAL_BULLMQ === "modal")
    (0, queue_js_2.setDefaultStore)(new modalStore_js_2.ModalStore());
