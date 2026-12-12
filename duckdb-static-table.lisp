;;;; duckdb-static-table.lisp

(in-package :duckdb-api)

(defvar *static-table-type-map* nil
  "Can be bound to an alist mapping CL types to DuckDB type keywords for
automatically inferring column types in static tables.")

(defvar *global-static-tablespace* (make-hash-table :test 'equal))

(defvar *static-table-bindings* nil)
(defvar *static-tablespace* (make-hash-table :test 'equal))
#+bordeaux-threads
(defvar *static-tablespace-lock* (bt:make-lock "DuckDB static tables"))

(defmacro with-static-tablespace-lock (&body body)
  #+bordeaux-threads `(bt:with-lock-held (*static-tablespace-lock*) ,@body)
  #-bordeaux-threads `(progn ,@body))

(defclass static-column ()
  ((name :initarg :name :accessor static-column-name)
   (values :initarg :values :accessor static-column-values)
   (value-count :initarg :value-count :accessor static-column-value-count)
   (length :initarg :length :accessor static-column-length)
   (type :initarg :type :accessor static-column-type)
   (is-specialized :initarg :is-specialized :accessor static-column-specialized-p)))

(defun get-global-table-columns (table-name)
  (with-static-tablespace-lock
    (gethash table-name *global-static-tablespace*)))

(defun add-global-table-reference (table-name columns)
  (with-static-tablespace-lock
    (setf (gethash table-name *global-static-tablespace*) columns)))

(defun clear-global-table-reference (table-name)
  (with-static-tablespace-lock
    (remhash table-name *global-static-tablespace*)))

(defun clear-global-table-references ()
  (with-static-tablespace-lock
    (clrhash *global-static-tablespace*)))

(defun set-table-reference (table-id value)
  (with-static-tablespace-lock
    (setf (gethash table-id *static-tablespace*) value)))

(defun add-table-reference (columns)
  (let ((table-id (fuuid:to-string (fuuid:make-v4))))
    (set-table-reference table-id columns)
    table-id))

(defun clear-table-reference (table-id)
  (with-static-tablespace-lock
    (remhash table-id *static-tablespace*)))

(defun get-table-reference (table-id)
  (with-static-tablespace-lock
    (gethash table-id *static-tablespace*)))

(defun get-table-id (name)
  (alexandria:assoc-value *static-table-bindings* name :test #'string=))

(eval-when (:compile-toplevel)
  (defun static-table-column-types ()
    '(((simple-array bit) :duckdb-boolean)
      ((simple-array (unsigned-byte 8)) :duckdb-utinyint)
      ((simple-array (signed-byte 8)) :duckdb-tinyint)
      ((simple-array (unsigned-byte 16)) :duckdb-usmallint)
      ((simple-array (signed-byte 16)) :duckdb-smallint)
      ((simple-array (unsigned-byte 32)) :duckdb-uinteger)
      ((simple-array (signed-byte 32)) :duckdb-integer)
      ((simple-array (unsigned-byte 64)) :duckdb-ubigint)
      ((simple-array (signed-byte 64)) :duckdb-bigint)
      ((simple-array (signed-byte 128)) :duckdb-hugeint)
      ((simple-array (unsigned-byte 128)) :duckdb-uhugeint)
      ((simple-array single-float) :duckdb-float)
      ((simple-array double-float) :duckdb-double))))

(defmacro static-vector-type (vector)
  (alexandria:with-gensyms (specialized-type
                            unspecialized-type
                            type)
    `(let ((,specialized-type (typecase ,vector
                                ;; An unsupported element type can upgrade to T
                                ;; and make its clause match every simple vector.
                                ,@(loop :for clause :in (static-table-column-types)
                                        :for element-type := (second (first clause))
                                        :when (subtypep (upgraded-array-element-type element-type)
                                                        element-type)
                                          :collect clause))))
       (if ,specialized-type
           (values ,specialized-type t)
           (let* ((,type (type-of ,vector))
                  (,unspecialized-type
                    (alexandria:assoc-value *static-table-type-map*
                                            ,type
                                            :test #'subtypep)))
             (if ,unspecialized-type
                 (values ,unspecialized-type nil)
                 (error (format nil "unable to infer column type for ~A"
                                ,type))))))))

(defun make-static-column (name values column-type &key length)
  (let+ ((value-count (length values))
         (column-length (or length
                            value-count))
         ((&values type is-specialized) (or (values column-type nil)
                                            (static-vector-type values))))
    (make-instance 'static-column
                   :name name
                   :type type
                   :values values
                   :value-count value-count
                   :length column-length
                   :is-specialized is-specialized)))

(defun make-static-columns (columns)
  (loop :for (column-name . column) :in columns
        :for name := (if (stringp column-name)
                         column-name
                         (substitute #\_ #\- (string-downcase column-name)))
        :collect (etypecase column
                   (vector (make-static-column name column nil))
                   (list (apply #'make-static-column (cons name column))))))

(defun release-table-data (ptr)
  (clear-table-reference (pointer-address ptr))
  (foreign-free ptr))

(defcallback free-table-data :void ((ptr :pointer))
  (release-table-data ptr))

(defun install-table-data (info setter data)
  (let ((ptr (foreign-alloc :uint8)))
    (unwind-protect
         (progn
           (set-table-reference (pointer-address ptr) data)
           (funcall setter info ptr (callback free-table-data))
           (setf ptr nil))
      (when ptr (release-table-data ptr)))))

(defcallback static-table-bind :void ((info duckdb-bind-info))
  (handler-case
      (with-duckdb-value (table-name-param (duckdb-bind-get-parameter info 0))
        (with-free (p-name (duckdb-get-varchar table-name-param))
          (when (null-pointer-p p-name)
            (error "Expected a static table name."))
          (let* ((name (foreign-string-to-lisp p-name))
                 (table-id (get-table-id name))
                 (columns (if table-id (get-table-reference table-id)
                              (get-global-table-columns name))))
            (unless columns
              (error "Table ~S is undefined." name))
            (loop :for column :in columns
                  :for column-name := (static-column-name column)
                  :for duckdb-type := (static-column-type column)
                  :do (with-logical-type (type (duckdb-create-logical-type duckdb-type))
                        (duckdb-bind-add-result-column info column-name type)))
            ;; The address identifies this binding until DuckDB destroys it.
            ;; This keeps the declared columns available to execution threads
            ;; even after their Lisp table name is rebound or leaves scope.
            (install-table-data info #'duckdb-bind-set-bind-data columns))))
    (error (c)
      (duckdb-bind-set-error info
                             (format nil "static_table bind - ~a" c)))))

(defstruct static-table-scan
  columns
  ;; Each entry holds the original vector or the unconsumed list for this scan.
  values
  (index 0))

(defcallback static-table-init :void ((info duckdb-init-info))
  (handler-case
      (let* ((bind-data (duckdb-init-get-bind-data info))
             (columns (get-table-reference (pointer-address bind-data))))
        (install-table-data info #'duckdb-init-set-init-data
                            (make-static-table-scan
                             :columns columns :values (mapcar #'static-column-values columns))))
    (error (c)
      (duckdb-init-set-error info
                             (format nil "static_table init - ~a" c)))))

(defmacro copy-static-specialized-vector ()
  `(ecase duckdb-type
     ,@(loop :for (cl-type duckdb-type) :in (static-table-column-types)
             :for is-boolean := (eql duckdb-type :duckdb-boolean)
             :collect
             `(,duckdb-type
               (let ((vector values))
                 (declare (,cl-type vector))
                 (loop :for i fixnum :below vector-size
                       :for k fixnum :from index
                       :until (>= k data-length)
                       :do (setf (mem-aref data-ptr
                                           ',(if is-boolean
                                                 :uint8
                                                 (get-ffi-type duckdb-type))
                                           i)
                                 (aref vector k))
                       :finally (return i)))))))

(defmacro copy-static-values (is-vector)
  `(ecase duckdb-type
     ,@(loop
         :for (_ duckdb-type) :in (append `((nil :duckdb-varchar)
                                            (nil :duckdb-blob)
                                            (nil :duckdb-timestamp)
                                            (nil :duckdb-date)
                                            (nil :duckdb-time)
                                            (nil :duckdb-uuid))
                                          (static-table-column-types))
         :for is-string := (eql duckdb-type :duckdb-varchar)
         :for is-blob := (eql duckdb-type :duckdb-blob)
         :for is-boolean := (eql duckdb-type :duckdb-boolean)
         :collect
         `(,duckdb-type
           (loop :with validity-ptr
                   := (progn
                        (duckdb-vector-ensure-validity-writable vector)
                        (duckdb-vector-get-validity vector))
                 ,@(unless is-vector '(:with tail := values))
                 :for i fixnum :below vector-size
                 ,@(if is-vector
                       '(:for offset fixnum :from index :below data-length
                         :for v := (aref values offset))
                       '(:for v := (car tail)))
                 :for is-null := (or (and ,(not is-boolean)
                                          (null v))
                                     (eql v :null))
                 :for validity-bit-index := (mod i 64)
                 :for validity-value :of-type (unsigned-byte 64)
                   := (if (zerop validity-bit-index)
                          #xffffffffffffffff
                          validity-value)
                 ,@(unless is-vector '(:while tail :do (setf tail (cdr tail))))
                 :if is-null
                   ;; set as invalid
                   :do (setf (ldb (byte 1 validity-bit-index)
                                  validity-value)
                             0)
                 :else
                   :do ,(cond
                          (is-string
                           `(duckdb-vector-assign-string-element vector
                                                                 i
                                                                 v))
                          (is-blob
                           `(let ((l (length v)))
                              (with-foreign-object (ptr :uint8 l)
                                (dotimes (x l) (setf (mem-aref ptr :uint8 x)
                                                     (aref v x)))
                                (duckdb-vector-assign-string-element-len vector
                                                                         i
                                                                         ptr
                                                                         l))))
                          (is-boolean
                           `(setf (mem-aref data-ptr :uint8 i)
                                  (if (and (not (eql v :false)) v) 1 0)))
                          (t `(setf (mem-aref data-ptr
                                              ',(get-ffi-type duckdb-type) i)
                                    v)))
                 :when (eql validity-bit-index 63)
                   :do (setf (mem-aref validity-ptr :uint64 (floor i 64))
                             validity-value)
                 :finally
                    (progn
                      ,@(unless is-vector '((setf (car cursor) tail)))
                      (unless (zerop (mod i 64))
                        (setf (mem-aref validity-ptr :uint64 (floor i 64))
                              validity-value))
                      (return i)))))))

(defcallback static-table-function :void ((info duckdb-bind-info)
                                          (output duckdb-data-chunk))
  (handler-case
      (let* ((vector-size (duckdb-vector-size))
             (init-data (duckdb-function-get-init-data info))
             (scan (get-table-reference (pointer-address init-data)))
             (index (static-table-scan-index scan))
             (n (loop :for column :in (static-table-scan-columns scan)
                      :for cursor :on (static-table-scan-values scan)
                      :for values := (car cursor)
                      :for column-index :from 0
                      :for duckdb-type := (static-column-type column)
                      :for vector := (duckdb-data-chunk-get-vector output column-index)
                      :for data-length := (static-column-value-count column)
                      :for data-ptr := (duckdb-vector-get-data vector)
                      :for is-specialized := (static-column-specialized-p column)
                      :maximize (if is-specialized
                                    (copy-static-specialized-vector)
                                    (if (vectorp values)
                                        (copy-static-values t)
                                        (copy-static-values nil))))))
        (incf (static-table-scan-index scan) n)
        (duckdb-data-chunk-set-size output n))
    (error (c)
      (duckdb-function-set-error info
                                 (format nil "static_table function - ~a" c)))))

(defun register-static-table-function (connection)
  (with-table-function (function)
    (with-logical-type (type (duckdb-create-logical-type :duckdb-varchar))
      (duckdb-table-function-set-name function "static_table")
      (duckdb-table-function-add-parameter function type)
      (duckdb-table-function-set-bind function (callback static-table-bind))
      (duckdb-table-function-set-init function (callback static-table-init))
      (duckdb-table-function-set-function function (callback static-table-function))
      (duckdb-register-table-function connection function))))

(defcallback static-table-replacement :void ((info duckdb-replacement-scan-info)
                                             (table-name :string)
                                             (data (:pointer :void)))
  (declare (ignore data))
  (handler-case
      (let ((table-id (get-table-id table-name)))
        (when (or table-id (get-global-table-columns table-name))
          (duckdb-replacement-scan-set-function-name info "static_table")
          (with-duckdb-value (s (duckdb-create-varchar table-name))
            (duckdb-replacement-scan-add-parameter info s))))
    (error (c)
      (duckdb-replacement-scan-set-error
       info (format nil "static_table replacement - ~a" c)))))

(defun add-static-table-replacement-scan (database)
  (duckdb-add-replacement-scan database
                               (callback static-table-replacement)
                               (null-pointer)
                               (null-pointer)))
