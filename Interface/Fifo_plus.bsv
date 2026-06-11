import FIFOF :: *;
import Clocks :: *;
import FShow :: *;
import SpecialFIFOs :: *;
import PAClib :: *;
import Connectable :: *;
export PipeFifoMode(..);
export FlexBuf(..);
export PipeSink(..);
export EdgeBuf(..);
export SipBuf(..);
export PipeInB0Adapter(..);
export mkFlexBuf;
export mkEdgeBuf;
export mkSipBuf;
export mkPipeInB0Adapter;
export f_FIFOF_to_PipeOut;
export f_SyncFIFO_to_PipeOut;
export f_FIFOF_to_FlexBuf;
export f_SyncFIFO_to_FlexBuf;

typedef enum {
    Normal,
    Stream,
    Bypass,
    Pass,
    Sized,
    Unsafe
} PipeFifoMode deriving(Bits, Eq, FShow);



interface PipeSink#(type tData);
    method Action firstIn(tData dataIn);
    method Action notEmptyIn(Bool val);
    method Bool deqSignalOut;
    method Bool notFull;
endinterface

// ============================================================
// FlexBuf - 输入侧 enq / notFull，输出侧 PipeOut
// ============================================================
interface FlexBuf#(type tData);
    // 输入侧内接口
    method Action enq(tData data);
    method Bool notFull;

    // 输出侧接口
    interface PipeOut#(tData) pipeOut;
endinterface

interface EdgeBuf#(type tData);
    //边界输入侧接口
    interface PipeSink#(tData) inPort;
    
    //消费测接口
    method tData first;
    method Action deq;
    method Bool notEmpty;
endinterface

interface SipBuf#(type tData);
    interface PipeSink#(tData) inPort;
    interface PipeOut#(tData) pipeOut;
endinterface

interface PipeInB0Adapter#(type tData);
    method tData first;
    method Action deq;
    method Bool notEmpty;
    interface PipeSink#(tData) directIfc;
endinterface



function PipeOut#(anytype) toPipeOut(FIFOF#(anytype) queue);
    return f_FIFOF_to_PipeOut(queue);
endfunction


module mkPipeInB0Adapter(PipeInB0Adapter#(tData)) provisos (Bits#(tData, szData));
    Wire#(tData) dataWire <- mkWire;
    Wire#(Bool) validWire <- mkDWire(False);
    PulseWire ackPulse <- mkPulseWire;

    interface PipeSink directIfc;
        method Action firstIn(tData dataIn);
            dataWire <= dataIn;
        endmethod

        method Action notEmptyIn(Bool val);
            validWire <= val;
        endmethod

        method Bool deqSignalOut;
            return ackPulse;
        endmethod

        method Bool notFull;
            return !validWire;
        endmethod
    endinterface

    method tData first if (validWire);
        return dataWire;
    endmethod

    method Action deq if (validWire);
        ackPulse.send;
    endmethod

    method Bool notEmpty;
        return validWire;
    endmethod
endmodule

instance Connectable#(PipeOut#(t), PipeSink#(t));
    module mkConnection#(PipeOut#(t) fo, PipeSink#(t) fi)(Empty);
        mkConnection(fo.first, fi.firstIn);
        mkConnection(fo.notEmpty, fi.notEmptyIn);
        rule handleDeq;
            if (fi.deqSignalOut) begin
                fo.deq;
            end
        endrule
    endmodule
endinstance

instance Connectable#(PipeSink#(t), PipeOut#(t));
    module mkConnection#(PipeSink#(t) fi, PipeOut#(t) fo)(Empty);
        mkConnection(fo, fi);
    endmodule
endinstance


function PipeOut#(tData) f_FIFOF_to_PipeOut(FIFOF#(tData) fifo);
    return (interface PipeOut;
                // Keep method scheduling aligned with the standard toPipeOut(FIFOF)
                // path to avoid introducing extra explicit-guard dependencies.
                method first = fifo.first;
                method deq = fifo.deq;

                method Bool notEmpty;
                    return fifo.notEmpty;
                endmethod
            endinterface);
endfunction


function PipeOut#(tData) f_SyncFIFO_to_PipeOut(SyncFIFOIfc#(tData) syncFifo);
    return (interface PipeOut;
                method first = syncFifo.first;
                method deq = syncFifo.deq;

                method Bool notEmpty;
                    return syncFifo.notEmpty;
                endmethod
            endinterface);
endfunction


function FlexBuf#(tData) f_FIFOF_to_FlexBuf(FIFOF#(tData) fifo);
    return (interface FlexBuf;
                method Action enq(tData data) if (fifo.notFull);
                    fifo.enq(data);
                endmethod

                method Bool notFull;
                    return fifo.notFull;
                endmethod

                interface pipeOut = f_FIFOF_to_PipeOut(fifo);
            endinterface);
endfunction


function FlexBuf#(tData) f_SyncFIFO_to_FlexBuf(SyncFIFOIfc#(tData) syncFifo);
    return (interface FlexBuf;
                method Action enq(tData data) if (syncFifo.notFull);
                    syncFifo.enq(data);
                endmethod

                method Bool notFull;
                    return syncFifo.notFull;
                endmethod

                interface pipeOut = f_SyncFIFO_to_PipeOut(syncFifo);
            endinterface);
endfunction


// ============================================================
// 统一 PipeFifo  
// 支持：Normal / Stream / Bypass / Pass / Sized / Unsafe
// ============================================================
module mkFlexBuf#(
    PipeFifoMode modeSel,
    Integer depth
)(FlexBuf#(t))
provisos (Bits#(t, tSize));

    if (modeSel == Pass) begin
        Reg#(t)   dataReg  <- mkRegU;
        Reg#(Bool) validReg <- mkReg(False);
        PulseWire enqPulse <- mkPulseWire;
        PulseWire deqPulse <- mkPulseWire;
        Wire#(t)  enqData  <- mkWire;

        rule updateWireState;
            if (enqPulse && !deqPulse) begin
                dataReg <= enqData;
                validReg <= True;
            end
            else if (!enqPulse && deqPulse) begin
                validReg <= False;
            end
            else if (enqPulse && deqPulse) begin
                dataReg <= enqData;
            end
        endrule

        method Action enq(t data) if (!validReg || deqPulse);
            enqPulse.send;
            enqData <= data;
        endmethod

        method Bool notFull;
            return !validReg || deqPulse;
        endmethod

        interface PipeOut pipeOut;
            method t first if (validReg);
                return dataReg;
            endmethod

            method Action deq if (validReg);
                deqPulse.send;
            endmethod

            method Bool notEmpty;
                return validReg;
            endmethod
        endinterface
    end
    else begin
        FIFOF#(t) fifo;

        if (modeSel == Normal) begin
            fifo <- mkFIFOF;
        end
        else if (modeSel == Stream) begin
            fifo <- mkLFIFOF;
        end
        else if (modeSel == Bypass) begin
            fifo <- mkBypassFIFOF;
        end
        else if (modeSel == Sized) begin
            fifo <- mkSizedFIFOF(depth);
        end
        else if (modeSel == Unsafe) begin
            fifo <- mkUGFIFOF;
        end
        else begin
            fifo <- mkFIFOF;
        end

//      method Action enq(t data) if (fifo.notFull);
        method Action enq(t data);
            fifo.enq(data);
        endmethod

        method Bool notFull;
            return fifo.notFull;
        endmethod

        // MIGRATION_OLD: interface pipeOut = toPipeOut(fifo);
        interface PipeOut pipeOut;
            method first = fifo.first;
            method deq = fifo.deq;
            method notEmpty = fifo.notEmpty;
        endinterface
    end
endmodule


// ============================================================
// 直通输入 PipeFifo
// 输入侧：PipeInB0 + notFull
// 输出侧：first / deq / notEmpty
// ============================================================
module mkEdgeBuf#(
    PipeFifoMode modeSel,
    Integer depth
)(EdgeBuf#(t))
provisos (Bits#(t, tSize));

    if (modeSel == Pass) begin
        PipeInB0Adapter#(t) adapter <- mkPipeInB0Adapter;

        interface inPort = adapter.directIfc;
        method t first = adapter.first;
        method Action deq = adapter.deq;
        method Bool notEmpty = adapter.notEmpty;
    end
    else begin
        FIFOF#(t) innerFifo;

        if (modeSel == Normal) begin
            innerFifo <- mkFIFOF;
        end
        else if (modeSel == Stream) begin
            innerFifo <- mkLFIFOF;
        end
        else if (modeSel == Bypass) begin
            innerFifo <- mkBypassFIFOF;
        end
        else if (modeSel == Sized) begin
            innerFifo <- mkSizedFIFOF(depth);
        end
        else if (modeSel == Unsafe) begin
            innerFifo <- mkUGFIFOF;
        end
        else begin
            innerFifo <- mkFIFOF;
        end

        Wire#(t) dataWire <- mkWire;
        Wire#(Bool)  notEmptyWire <- mkWire;
        PulseWire deqSignalWire <- mkPulseWire;

        rule doEnq;
            if (notEmptyWire) begin
                innerFifo.enq(dataWire);
                deqSignalWire.send;
            end
        endrule

        method first = innerFifo.first;
        method deq = innerFifo.deq;
        method notEmpty = innerFifo.notEmpty;

         interface PipeSink inPort;
            method Action firstIn(t dataIn);
                dataWire <= dataIn;
            endmethod

            method Action notEmptyIn(Bool val);
                notEmptyWire <= val;
            endmethod

            method Bool deqSignalOut;
                return deqSignalWire;
            endmethod

            method Bool notFull;
            return innerFifo.notFull;
            endmethod
        endinterface
    end
endmodule


// ============================================================
// SipBuf: PipeSink 入 → PipeOut 出
// 输入侧: PipeSink（B0 握手），输出侧: PipeOut
// 统一封装 FIFOF，Pass 模式为单寄存器直通
// ============================================================
module mkSipBuf#(
    PipeFifoMode modeSel,
    Integer depth
)(SipBuf#(t))
provisos (Bits#(t, tSize));

    if (modeSel == Pass) begin
        Reg#(t)   dataReg  <- mkRegU;
        Reg#(Bool) validReg <- mkReg(False);
        PulseWire enqPulse <- mkPulseWire;
        PulseWire deqPulse <- mkPulseWire;
        Wire#(t)  enqData  <- mkWire;

        rule updateWireState;
            if (enqPulse && !deqPulse) begin
                dataReg <= enqData;
                validReg <= True;
            end
            else if (!enqPulse && deqPulse) begin
                validReg <= False;
            end
            else if (enqPulse && deqPulse) begin
                dataReg <= enqData;
            end
        endrule

        interface PipeSink inPort;
            method Action firstIn(t dataIn);
                enqData <= dataIn;
            endmethod

            method Action notEmptyIn(Bool val);
                if (val && (!validReg || deqPulse)) begin
                    enqPulse.send;
                end
            endmethod

            method Bool deqSignalOut;
                return enqPulse;
            endmethod

            method Bool notFull;
                return !validReg || deqPulse;
            endmethod
        endinterface

        interface PipeOut pipeOut;
            method t first if (validReg);
                return dataReg;
            endmethod

            method Action deq if (validReg);
                deqPulse.send;
            endmethod

            method Bool notEmpty;
                return validReg;
            endmethod
        endinterface
    end
    else begin
        FIFOF#(t) innerFifo;

        if (modeSel == Normal) begin
            innerFifo <- mkFIFOF;
        end
        else if (modeSel == Stream) begin
            innerFifo <- mkLFIFOF;
        end
        else if (modeSel == Bypass) begin
            innerFifo <- mkBypassFIFOF;
        end
        else if (modeSel == Sized) begin
            innerFifo <- mkSizedFIFOF(depth);
        end
        else if (modeSel == Unsafe) begin
            innerFifo <- mkUGFIFOF;
        end
        else begin
            innerFifo <- mkFIFOF;
        end

        Wire#(t) dataWire <- mkWire;
        Wire#(Bool) notEmptyWire <- mkWire;
        PulseWire deqSignalWire <- mkPulseWire;

        rule doEnq;
            if (notEmptyWire && innerFifo.notFull) begin
                innerFifo.enq(dataWire);
                deqSignalWire.send;
            end
        endrule

        interface PipeSink inPort;
            method Action firstIn(t dataIn);
                dataWire <= dataIn;
            endmethod

            method Action notEmptyIn(Bool val);
                notEmptyWire <= val;
            endmethod

            method Bool deqSignalOut;
                return deqSignalWire;
            endmethod

            method Bool notFull;
                return innerFifo.notFull;
            endmethod
        endinterface

        interface PipeOut pipeOut;
            method first = innerFifo.first;
            method deq = innerFifo.deq;
            method notEmpty = innerFifo.notEmpty;
        endinterface
    end
endmodule





